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
  # Response encoding maintains a per-connection `EncTable` bounded by
  # the peer's `SETTINGS_HEADER_TABLE_SIZE` (and capped at 4 096 octets).
  # Every sizing, eviction, ring-slot, static-table, and integer-encoding
  # decision comes from `MuroPlug.H2.Hpack`. Sensitive fields are always
  # encoded as never-indexed literals and are never stored in `EncTable`.
  # `encode/1` remains as a stateless encoder for standalone callers.

  alias MuroPlug.H2.{Hpack, Huffman, Sem}

  @max_string 65_536 |> div(2)
  @max_enc_table 4_096
  @max_index_entry 512
  @max_table_updates 8

  defmodule Table do
    @moduledoc false
    # The decoder's dynamic table. `slots` is `ringSlots(limit)`, `top`
    # the slot of the newest entry, `used` the octets all entries cost.
    defstruct ents: %{}, top: 0, count: 0, used: 0, cap: 0, limit: 0, slots: 0

    @type t :: %__MODULE__{}
  end

  defmodule EncTable do
    @moduledoc false
    # The encoder's dynamic table, bounded by the peer's
    # `SETTINGS_HEADER_TABLE_SIZE` (capped at `@max_enc_table`).
    # `ents` is the FIFO ring of `{name, value, octets, seq}` keyed by
    # ring slot; `by_pair` maps `{name, value}` to the newest live `seq`.
    # `min_cap` and `cap_dirty` track RFC 7541 section 4.2 size updates
    # to emit at the start of the next header block.
    defstruct ents: %{},
              by_pair: %{},
              top: 0,
              count: 0,
              used: 0,
              cap: 0,
              slots: 0,
              seq: 0,
              min_cap: nil,
              cap_dirty: false

    @type t :: %__MODULE__{}
  end

  @doc "An empty decoder table for `SETTINGS_HEADER_TABLE_SIZE` `limit`."
  @spec new_table(non_neg_integer()) :: Table.t()
  def new_table(limit) do
    slots = Hpack.ringSlots(limit)
    %Table{limit: limit, cap: limit, slots: slots, top: max(slots - 1, 0)}
  end

  @doc "An empty encoder table for a peer `SETTINGS_HEADER_TABLE_SIZE` `limit`."
  @spec new_enc_table(non_neg_integer()) :: EncTable.t()
  def new_enc_table(limit) do
    cap = min(limit, @max_enc_table)
    slots = Hpack.ringSlots(@max_enc_table)
    %EncTable{cap: cap, slots: slots, top: max(slots - 1, 0)}
  end

  @doc "Apply a peer `SETTINGS_HEADER_TABLE_SIZE` update to the encoder table."
  @spec resize_enc_table(EncTable.t(), non_neg_integer()) :: EncTable.t()
  def resize_enc_table(%EncTable{} = t, peer_limit) do
    new_cap = min(peer_limit, @max_enc_table)

    if new_cap == t.cap do
      t
    else
      min_cap =
        if new_cap < t.cap do
          case t.min_cap do
            nil -> new_cap
            prev -> min(prev, new_cap)
          end
        else
          t.min_cap
        end

      t = %{t | cap: new_cap, min_cap: min_cap, cap_dirty: true}
      enc_evict_while(t, fn cur -> Hpack.overCap(cur.used, cur.cap) end)
    end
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
  def decode(%Table{} = table, block, mode, true, max_fields) when is_binary(block) do
    walk_keep(table, block, 0, byte_size(block), false, mode, max_fields, [], 0, 0, Sem.hsInit())
  end

  def decode(%Table{} = table, block, _mode, false, max_fields) when is_binary(block) do
    walk_drop(table, block, 0, byte_size(block), false, max_fields, 0, 0)
  end

  defp walk_keep(table, _block, off, size, _seen, _mode, _max, acc, _n, _updates, hs)
       when off >= size,
       do: {:ok, table, :lists.reverse(acc), hs}

  defp walk_keep(table, block, off, size, seen, mode, max, acc, n, updates, hs) do
    fld = parse_field(block, off, table, seen)

    case Hpack.fldSt(fld) do
      0 ->
        rep = Hpack.fldRep(fld)
        idx = Hpack.fldIdx(fld)
        next = Hpack.fldNext(fld)

        if next <= off or next > size do
          {:error, 9}
        else
          step_keep(table, block, size, seen, mode, max, acc, n, updates, hs, fld, rep, idx, next)
        end

      st ->
        {:error, Hpack.h2Code(st)}
    end
  end

  # Dynamic table size update (representation 2).
  defp step_keep(
         _table,
         _block,
         _size,
         _seen,
         _mode,
         _max,
         _acc,
         _n,
         updates,
         _hs,
         _fld,
         2,
         _new_cap,
         _next
       )
       when updates >= @max_table_updates,
       do: {:error, 11}

  defp step_keep(table, block, size, seen, mode, max, acc, n, updates, hs, fld, 2, new_cap, next) do
    walk_keep(
      set_cap(table, new_cap),
      block,
      next,
      size,
      Hpack.seenAfter(seen, fld),
      mode,
      max,
      acc,
      n,
      updates + 1,
      hs
    )
  end

  defp step_keep(
         _table,
         _block,
         _size,
         _seen,
         _mode,
         max,
         _acc,
         n,
         _updates,
         _hs,
         _fld,
         _rep,
         _idx,
         _next
       )
       when n >= max,
       do: {:error, 11}

  # Indexed field (representation 0): the common case on warm connections.
  defp step_keep(table, block, size, seen, mode, max, acc, n, updates, hs, fld, 0, idx, next) do
    case lookup(table, idx) do
      {:ok, name, value} ->
        walk_keep(
          table,
          block,
          next,
          size,
          Hpack.seenAfter(seen, fld),
          mode,
          max,
          [{name, value} | acc],
          n + 1,
          updates,
          Sem.fieldStep(mode, hs, name, value)
        )

      {:error, _} = err ->
        err
    end
  end

  # Literal field (representations 1, 3, 4).
  defp step_keep(table, block, size, seen, mode, max, acc, n, updates, hs, fld, rep, idx, next) do
    with {:ok, name} <- field_name(table, block, fld, idx),
         {:ok, value} <-
           string(
             block,
             Hpack.fldValueOff(fld),
             Hpack.fldValueLen(fld),
             Hpack.fldValueHuff(fld)
           ) do
      table = if rep == 1, do: add(table, name, value), else: table

      walk_keep(
        table,
        block,
        next,
        size,
        Hpack.seenAfter(seen, fld),
        mode,
        max,
        [{name, value} | acc],
        n + 1,
        updates,
        Sem.fieldStep(mode, hs, name, value)
      )
    end
  end

  defp walk_drop(table, _block, off, size, _seen, _max, _n, _updates) when off >= size,
    do: {:ok, table, [], Sem.hsInit()}

  defp walk_drop(table, block, off, size, seen, max, n, updates) do
    fld = parse_field(block, off, table, seen)

    case Hpack.fldSt(fld) do
      0 ->
        rep = Hpack.fldRep(fld)
        idx = Hpack.fldIdx(fld)
        next = Hpack.fldNext(fld)

        if next <= off or next > size do
          {:error, 9}
        else
          step_drop(table, block, size, seen, max, n, updates, fld, rep, idx, next)
        end

      st ->
        {:error, Hpack.h2Code(st)}
    end
  end

  defp step_drop(_table, _block, _size, _seen, _max, _n, updates, _fld, 2, _new_cap, _next)
       when updates >= @max_table_updates,
       do: {:error, 11}

  defp step_drop(table, block, size, seen, max, n, updates, fld, 2, new_cap, next) do
    walk_drop(
      set_cap(table, new_cap),
      block,
      next,
      size,
      Hpack.seenAfter(seen, fld),
      max,
      n,
      updates + 1
    )
  end

  defp step_drop(_table, _block, _size, _seen, max, n, _updates, _fld, _rep, _idx, _next)
       when n >= max,
       do: {:error, 11}

  defp step_drop(table, block, size, seen, max, n, updates, fld, 0, idx, next) do
    case lookup(table, idx) do
      {:ok, _name, _value} ->
        walk_drop(table, block, next, size, Hpack.seenAfter(seen, fld), max, n + 1, updates)

      {:error, _} = err ->
        err
    end
  end

  defp step_drop(table, block, size, seen, max, n, updates, fld, rep, idx, next) do
    with {:ok, name} <- field_name(table, block, fld, idx),
         {:ok, value} <-
           string(
             block,
             Hpack.fldValueOff(fld),
             Hpack.fldValueLen(fld),
             Hpack.fldValueHuff(fld)
           ) do
      table = if rep == 1, do: add(table, name, value), else: table
      walk_drop(table, block, next, size, Hpack.seenAfter(seen, fld), max, n + 1, updates)
    end
  end

  defp field_name(_table, block, fld, 0),
    do:
      string(
        block,
        Hpack.fldNameOff(fld),
        Hpack.fldNameLen(fld),
        Hpack.fldNameHuff(fld)
      )

  defp field_name(table, _block, _fld, idx) do
    case lookup(table, idx) do
      {:ok, name, _value} -> {:ok, name}
      {:error, _} = err -> err
    end
  end

  defp string(block, off, len, 0), do: {:ok, binary_part(block, off, len)}

  defp string(_block, _off, len, _huff) when len > @max_string, do: {:error, 9}

  defp string(block, off, len, _huff) do
    case Huffman.decode(binary_part(block, off, len)) do
      {:ok, value} -> {:ok, value}
      :error -> {:error, 9}
    end
  end

  # The book's `parseField`, minus one pass over each Huffman string: it
  # decodes a string to check it, and `string/4` decodes it again to read it
  # and rejects the same strings. So literals are read here with the book's
  # own integer, index and bounds rules.
  defp parse_field(block, off, table, seen) do
    case Hpack.repOf(Hpack.oct(block, off)) do
      :repIncremental -> parse_literal(block, off, 1, 6, table)
      :repNever -> parse_literal(block, off, 3, 4, table)
      :repWithout -> parse_literal(block, off, 4, 4, table)
      _no_strings -> Hpack.parseField(block, off, table.count, table.limit, seen)
    end
  end

  defp parse_literal(block, off, rep, prefix, table) do
    case Hpack.decodeInt(block, off, prefix) do
      {:intres, 0, 0, next} ->
        case read_string(block, next) do
          {:str, 0, name_off, name_len, huff, next} ->
            literal_value(block, off, rep, 0, {name_off, name_len, huff}, next)

          {:str, st, _, _, _, _} ->
            Hpack.fldFail(st, rep, off)
        end

      {:intres, 0, idx, next} ->
        case Hpack.indexSt(idx, table.count) do
          0 -> literal_value(block, off, rep, idx, {0, 0, 0}, next)
          st -> Hpack.fldFail(st, rep, off)
        end

      {:intres, st, _, _} ->
        Hpack.fldFail(st, rep, off)
    end
  end

  defp literal_value(block, off, rep, idx, {name_off, name_len, name_huff}, next) do
    case read_string(block, next) do
      {:str, 0, value_off, value_len, huff, next} ->
        {:fld, 0, rep, idx, name_off, name_len, name_huff, value_off, value_len, huff, next}

      {:str, st, _, _, _, _} ->
        Hpack.fldFail(st, rep, off)
    end
  end

  # `strBody` checks Huffman strings only when told the string is one.
  defp read_string(block, off) do
    str = Hpack.strBody(block, 0, Hpack.decodeInt(block, off, 7))
    put_elem(str, 4, Hpack.bitOf(Hpack.oct(block, off), 128))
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

  @doc """
  Encode `fields` (lowercase names, `:status` first) as one header block
  using the connection's encoder dynamic table.
  """
  @spec encode_with_table(EncTable.t(), fields()) :: {EncTable.t(), binary()}
  def encode_with_table(%EncTable{cap_dirty: false} = t, fields) do
    encode_fields_with_table(t, fields, <<>>)
  end

  def encode_with_table(%EncTable{cap_dirty: true, cap: cap, min_cap: min_cap} = t, fields) do
    acc =
      if min_cap != nil and min_cap < cap do
        <<>>
        |> then(&encode_int(min_cap, 5, 32, &1))
        |> then(&encode_int(cap, 5, 32, &1))
      else
        encode_int(cap, 5, 32, <<>>)
      end

    encode_fields_with_table(%{t | min_cap: nil, cap_dirty: false}, fields, acc)
  end

  defp encode_fields_with_table(t, [], acc), do: {t, acc}

  defp encode_fields_with_table(t, [{name, value} | rest], acc) do
    {t, acc} = encode_field_with_table(t, name, value, acc)
    encode_fields_with_table(t, rest, acc)
  end

  # `:status` is always the first response header and almost always hits
  # the static table (200/204/304/400/404/500).
  defp encode_field_with_table(t, ":status", value, acc) do
    case Hpack.staticFull(":status", value) do
      0 -> encode_dynamic_or_literal(t, ":status", value, acc)
      idx -> {t, encode_int(idx, 7, 128, acc)}
    end
  end

  defp encode_field_with_table(t, name, value, acc) do
    case Map.get(t.by_pair, {name, value}) do
      entry_seq when is_integer(entry_seq) ->
        idx = Hpack.staticCount() + 1 + (t.seq - entry_seq)
        {t, encode_int(idx, 7, 128, acc)}

      nil ->
        case Hpack.staticFull(name, value) do
          0 -> encode_miss(t, name, value, acc)
          idx -> {t, encode_int(idx, 7, 128, acc)}
        end
    end
  end

  defp encode_dynamic_or_literal(t, name, value, acc) do
    case Map.get(t.by_pair, {name, value}) do
      entry_seq when is_integer(entry_seq) ->
        idx = Hpack.staticCount() + 1 + (t.seq - entry_seq)
        {t, encode_int(idx, 7, 128, acc)}

      nil ->
        encode_miss(t, name, value, acc)
    end
  end

  defp encode_miss(t, name, value, acc) do
    if sensitive?(name) do
      {t, encode_literal_tag(name, value, 16, 4, acc)}
    else
      nlen = byte_size(name)
      vlen = byte_size(value)
      e = Hpack.entryOctets(nlen, vlen)

      if t.cap > 0 and nlen + vlen <= @max_index_entry and Hpack.entryFits(e, t.cap) do
        acc = encode_literal_tag(name, value, 64, 6, acc)
        {enc_add(t, name, value, e), acc}
      else
        {t, encode_literal_tag(name, value, 0, 4, acc)}
      end
    end
  end

  defp enc_evict(%EncTable{count: 0} = t), do: t

  defp enc_evict(%EncTable{} = t) do
    o = Hpack.ringOldest(t.top, t.count, t.slots)
    {{name, value, size, entry_seq}, ents} = Map.pop!(t.ents, o)

    by_pair =
      case Map.get(t.by_pair, {name, value}) do
        ^entry_seq -> Map.delete(t.by_pair, {name, value})
        _ -> t.by_pair
      end

    %{
      t
      | ents: ents,
        by_pair: by_pair,
        used: Hpack.evictOne(t.used, size),
        count: t.count - 1
    }
  end

  defp enc_evict_while(%EncTable{count: 0} = t, _pred), do: t

  defp enc_evict_while(%EncTable{} = t, pred),
    do: if(pred.(t), do: enc_evict_while(enc_evict(t), pred), else: t)

  defp enc_add(%EncTable{} = t, name, value, e) do
    t =
      t
      |> enc_evict_while(fn cur -> Hpack.mustEvict(cur.used, e, cur.cap) end)
      |> enc_evict_while(fn cur -> cur.count >= cur.slots end)

    top = Hpack.ringNext(t.top, t.slots)
    seq = t.seq + 1

    %{
      t
      | top: top,
        ents: Map.put(t.ents, top, {name, value, e, seq}),
        by_pair: Map.put(t.by_pair, {name, value}, seq),
        count: t.count + 1,
        used: t.used + e,
        seq: seq
    }
  end

  @doc """
  Encode `fields` (lowercase names, `:status` first) as one stateless header block.
  """
  @spec encode(fields()) :: binary()
  def encode(fields), do: encode_fields(fields, <<>>)

  @doc false
  @spec encode_field(binary(), binary(), binary()) :: binary()
  def encode_field(name, value, acc) do
    case Hpack.staticFull(name, value) do
      0 -> encode_literal(name, value, acc)
      idx -> encode_int(idx, 7, 128, acc)
    end
  end

  defp encode_fields([], acc), do: acc

  defp encode_fields([{name, value} | rest], acc),
    do: encode_fields(rest, encode_field(name, value, acc))

  # Literal, not indexed (rep 4), or never indexed (rep 3) for fields an
  # intermediary must not index.
  defp encode_literal(name, value, acc) do
    tag = if sensitive?(name), do: 16, else: 0
    encode_literal_tag(name, value, tag, 4, acc)
  end

  defp encode_literal_tag(name, value, tag, prefix, acc) do
    case Hpack.staticNameIx(name) do
      0 ->
        acc = encode_int(0, prefix, tag, acc)
        acc = encode_int(byte_size(name), 7, 0, acc)
        acc = <<acc::binary, name::binary>>
        acc = encode_int(byte_size(value), 7, 0, acc)
        <<acc::binary, value::binary>>

      ix ->
        acc = encode_int(ix, prefix, tag, acc)
        acc = encode_int(byte_size(value), 7, 0, acc)
        <<acc::binary, value::binary>>
    end
  end

  defp sensitive?("authorization"), do: true
  defp sensitive?("proxy-authorization"), do: true
  defp sensitive?("set-cookie"), do: true
  defp sensitive?("cookie"), do: true
  defp sensitive?(_), do: false

  defp encode_int(v, n, tag, acc) do
    case Hpack.intLen(v, n) do
      1 -> <<acc::binary, Hpack.intOctet(v, n, tag, 0)>>
      2 -> <<acc::binary, Hpack.intOctet(v, n, tag, 0), Hpack.intOctet(v, n, tag, 1)>>
      len -> encode_int_loop(v, n, tag, 0, len, acc)
    end
  end

  defp encode_int_loop(_v, _n, _tag, i, len, acc) when i == len, do: acc

  defp encode_int_loop(v, n, tag, i, len, acc),
    do: encode_int_loop(v, n, tag, i + 1, len, <<acc::binary, Hpack.intOctet(v, n, tag, i)>>)
end
