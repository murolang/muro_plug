defmodule MuroPlug.H2.Headers do
  @moduledoc false
  # The host side of HPACK (RFC 7541) for one HTTP/2 connection.
  #
  # `http2/hpack.muro` in `muro_http` (emitted to `MuroPlug.H2.Hpack`) decides
  # every fact about a header block: how a prefixed integer, a string and
  # a field representation decode, what a Huffman code means, what the
  # static table holds, how many octets a dynamic-table entry costs and
  # when the table must evict. It does not hold the table's strings.
  # `Table` is that storage, a map of ring slots, indexed by the book's
  # `ringSlot` and sized by its `ringSlots`.
  #
  # `http2/h2sem.muro` in `muro_http` (`MuroPlug.H2.Sem`) judges each decoded
  # field and the whole block (RFC 9113 section 8).
  #
  # The response encoder is stateless: every field is an indexed field of
  # the static table, or a literal that is not added to a dynamic table
  # (and never indexed for credentials). A peer's
  # `SETTINGS_HEADER_TABLE_SIZE` therefore never has to be tracked, and a
  # rejected block cannot move any table.

  alias MuroPlug.H2.{Hpack, Sem}

  @max_string 65_536 |> div(2)

  defmodule Table do
    @moduledoc false
    # The decoder's dynamic table. `slots` is `ringSlots(limit)`, `top`
    # the slot of the newest entry, `used` the octets all entries cost.
    defstruct ents: %{}, top: 0, count: 0, used: 0, cap: 0, limit: 0, slots: 0

    @type t :: %__MODULE__{}
  end

  @doc "An empty decoder table for `SETTINGS_HEADER_TABLE_SIZE` `limit`."
  @spec new_table(non_neg_integer()) :: Table.t()
  def new_table(limit) do
    slots = Hpack.ringSlots(limit)
    %Table{limit: limit, cap: limit, slots: slots, top: max(slots - 1, 0)}
  end

  ## Decoding

  @type fields :: [{binary(), binary()}]

  @doc """
  Decode one complete header block.

  `mode` is `:mRequest` or `:mTrailer`. With `keep` false the block is
  decoded for its effect on the table only: no field is judged and none
  is returned. Returns `{:ok, table, fields, hs}` with `hs` the
  `h2sem` state before `blockEnd`, or `{:error, code}` with the HTTP/2
  error code of a connection error.
  """
  @spec decode(Table.t(), binary(), :mRequest | :mTrailer, boolean(), pos_integer()) ::
          {:ok, Table.t(), fields(), tuple()} | {:error, non_neg_integer()}
  def decode(%Table{} = table, block, mode, keep, max_fields) when is_binary(block) do
    walk(table, block, 0, byte_size(block), false, mode, keep, max_fields, [], 0, Sem.hsInit())
  end

  defp walk(table, _block, off, size, _seen, _mode, _keep, _max, acc, _n, hs) when off >= size,
    do: {:ok, table, :lists.reverse(acc), hs}

  defp walk(table, block, off, size, seen, mode, keep, max, acc, n, hs) do
    fld = Hpack.parseField(block, off, table.count, table.limit, seen)

    case Hpack.fldSt(fld) do
      0 -> field(table, block, off, size, seen, mode, keep, max, acc, n, hs, fld)
      st -> {:error, Hpack.h2Code(st)}
    end
  end

  defp field(table, block, off, size, seen, mode, keep, max, acc, n, hs, fld) do
    rep = Hpack.fldRep(fld)
    idx = Hpack.fldIdx(fld)

    with {:ok, table, kept} <- apply_field(table, block, fld, rep, idx, keep, n, max) do
      {acc, n, hs} =
        case kept do
          nil ->
            {acc, n, hs}

          {name, value} ->
            {[{name, value} | acc], n + 1, Sem.fieldStep(mode, hs, name, value)}
        end

      next = Hpack.fldNext(fld)

      if next <= off or next > size do
        {:error, 9}
      else
        walk(table, block, next, size, Hpack.seenAfter(seen, fld), mode, keep, max, acc, n, hs)
      end
    end
  end

  # A dynamic table size update (representation 2).
  defp apply_field(table, _block, _fld, 2, new_cap, _keep, _n, _max),
    do: {:ok, set_cap(table, new_cap), nil}

  defp apply_field(_table, _block, _fld, _rep, _idx, true, n, max) when n >= max,
    do: {:error, 11}

  defp apply_field(table, block, fld, rep, idx, keep, _n, _max) do
    with {:ok, name, value} <- indexed(table, rep, idx),
         {:ok, name} <- literal_name(block, fld, rep, idx, name),
         {:ok, value} <- literal_value(block, fld, rep, value),
         {:ok, table} <- insert(table, rep, name, value) do
      if keep, do: {:ok, table, {name, value}}, else: {:ok, table, nil}
    end
  end

  # Indexed field (rep 0), or a literal that names an indexed entry.
  defp indexed(table, rep, idx) when rep == 0 or idx != 0, do: lookup(table, idx)
  defp indexed(_table, _rep, _idx), do: {:ok, nil, nil}

  defp literal_name(block, fld, rep, 0, _name) when rep != 0,
    do:
      string(
        block,
        Hpack.fldNameOff(fld),
        Hpack.fldNameLen(fld),
        Hpack.fldNameHuff(fld)
      )

  defp literal_name(_block, _fld, _rep, _idx, name), do: {:ok, name}

  defp literal_value(block, fld, rep, _value) when rep != 0,
    do:
      string(
        block,
        Hpack.fldValueOff(fld),
        Hpack.fldValueLen(fld),
        Hpack.fldValueHuff(fld)
      )

  defp literal_value(_block, _fld, _rep, value), do: {:ok, value}

  defp insert(table, 1, name, value), do: {:ok, add(table, name, value)}
  defp insert(table, _rep, _name, _value), do: {:ok, table}

  defp string(block, off, len, 0), do: {:ok, binary_part(block, off, len)}

  defp string(_block, _off, len, _huff) when len > @max_string, do: {:error, 9}

  defp string(block, off, len, _huff) do
    {st, acc} =
      block
      |> binary_part(off, len)
      |> :binary.bin_to_list()
      |> Enum.reduce({Hpack.hdStart(), []}, fn b, {st, acc} ->
        st = Hpack.huffOctet(st, b)

        acc =
          case Hpack.hdCount(st) do
            0 -> acc
            1 -> [Hpack.hdSym1(st) | acc]
            _ -> [Hpack.hdSym2(st), Hpack.hdSym1(st) | acc]
          end

        {st, acc}
      end)

    case Hpack.huffEnd(st) do
      0 -> {:ok, acc |> :lists.reverse() |> :erlang.list_to_binary()}
      _ -> {:error, 9}
    end
  end

  # A static entry, a dynamic one, or a connection COMPRESSION_ERROR.
  defp lookup(table, idx) do
    cond do
      Hpack.staticValid(idx) ->
        {:ok, Hpack.staticName(idx), Hpack.staticValue(idx)}

      idx < 62 or table.slots == 0 ->
        {:error, 9}

      true ->
        pos = Hpack.dynPos(idx)

        if pos >= table.count do
          {:error, 9}
        else
          {name, value, _size} =
            Map.fetch!(table.ents, Hpack.ringSlot(table.top, pos, table.slots))

          {:ok, name, value}
        end
    end
  end

  ## The dynamic table (RFC 7541 sections 4.1 to 4.4)

  defp evict(%Table{count: 0} = t), do: t

  defp evict(%Table{} = t) do
    o = Hpack.ringOldest(t.top, t.count, t.slots)
    {{_n, _v, size}, ents} = Map.pop!(t.ents, o)
    %{t | ents: ents, used: Hpack.evictOne(t.used, size), count: t.count - 1}
  end

  defp evict_while(%Table{count: 0} = t, _pred), do: t

  defp evict_while(%Table{} = t, pred),
    do: if(pred.(t), do: evict_while(evict(t), pred), else: t)

  defp set_cap(%Table{} = t, cap),
    do: evict_while(%{t | cap: cap}, fn t -> Hpack.overCap(t.used, t.cap) end)

  @doc false
  def add(%Table{} = t, name, value) do
    e = Hpack.entryOctets(byte_size(name), byte_size(value))

    if t.slots == 0 or not Hpack.entryFits(e, t.cap) do
      # An entry larger than the table empties it and is not added.
      evict_while(t, fn t ->
        Hpack.mustEvict(t.used, e, t.cap) or t.slots == 0 or t.count >= t.slots
      end)
    else
      t =
        t
        |> evict_while(fn t -> Hpack.mustEvict(t.used, e, t.cap) end)
        |> evict_while(fn t -> t.count >= t.slots end)

      if t.count >= t.slots or not Hpack.entryFits(e, t.cap) do
        t
      else
        top = Hpack.ringNext(t.top, t.slots)

        %{
          t
          | top: top,
            ents: Map.put(t.ents, top, {name, value, e}),
            count: t.count + 1,
            used: t.used + e
        }
      end
    end
  end

  ## Encoding

  @sensitive ["authorization", "proxy-authorization", "set-cookie", "cookie"]

  @doc """
  Encode `fields` (lowercase names, `:status` first) as one header block.
  """
  @spec encode(fields()) :: binary()
  def encode(fields) do
    fields |> Enum.map(&encode_field/1) |> IO.iodata_to_binary()
  end

  defp encode_field({name, value}) do
    case Hpack.staticFull(name, value) do
      0 -> literal(name, value)
      idx -> int(idx, 7, 128)
    end
  end

  # Literal, not indexed (rep 4), or never indexed (rep 3) for fields an
  # intermediary must not index.
  defp literal(name, value) do
    {prefix, tag} = if name in @sensitive, do: {4, 16}, else: {4, 0}

    case Hpack.staticNameIx(name) do
      0 -> [int(0, prefix, tag), raw(name), raw(value)]
      ix -> [int(ix, prefix, tag), raw(value)]
    end
  end

  defp raw(s), do: [int(byte_size(s), 7, 0), s]

  defp int(v, n, tag) do
    len = Hpack.intLen(v, n)
    for i <- 0..(len - 1), into: <<>>, do: <<Hpack.intOctet(v, n, tag, i)>>
  end
end
