defmodule MuroPlug.H2.Huffman do
  @moduledoc false
  # HPACK Huffman decoding (RFC 7541 5.2) four bits at a time.
  #
  # The book decides what a code means one bit at a time (`hdBit/2`). A
  # decoder between two bits is one of 256 prefixes, so the book's answers
  # for every prefix and every nibble fit in a table, computed here from the
  # book at compile time. Running the table is running the book.

  alias MuroPlug.H2.Hpack

  # A code is at least 5 bits, so a nibble finishes at most one symbol.
  step = fn {code, bits}, nibble ->
    start = Hpack.hdClear({:hd, code, bits, 0, 0, 0, 0, 0})

    {:hd, code, bits, fault, _total, count, symbol, _} =
      Enum.reduce([8, 4, 2, 1], start, &Hpack.hdBit(&2, Hpack.bitOf(nibble, &1)))

    {if(fault == 0, do: {code, bits}, else: :fault), count, symbol}
  end

  walk = fn walk, frontier, seen ->
    next =
      for(prefix <- frontier, nibble <- 0..15, do: elem(step.(prefix, nibble), 0))
      |> Enum.uniq()
      |> Enum.reject(&(&1 == :fault or &1 in seen))

    if next == [], do: seen, else: walk.(walk, next, seen ++ next)
  end

  {:hd, code, bits, _, _, _, _, _} = Hpack.hdStart()
  prefixes = walk.(walk, [{code, bits}], [{code, bits}])
  index = prefixes |> Enum.with_index() |> Map.new()

  # Each cell is `next * 512 + symbol`, plus 256 when a symbol was finished,
  # or `:fault`.
  @table prefixes
         |> Enum.map(fn prefix ->
           0..15
           |> Enum.map(fn nibble ->
             case step.(prefix, nibble) do
               {:fault, _, _} -> :fault
               {next, 0, _} -> index[next] * 512
               {next, 1, symbol} -> index[next] * 512 + 256 + symbol
             end
           end)
           |> List.to_tuple()
         end)
         |> List.to_tuple()

  # The prefixes a string may end on: up to 7 bits of the EOS code.
  @ends prefixes
        |> Enum.map(fn {code, bits} -> Hpack.huffEnd({:hd, code, bits, 0, 0, 0, 0, 0}) == 0 end)
        |> List.to_tuple()

  @spec decode(binary()) :: {:ok, binary()} | :error
  def decode(coded), do: decode(coded, 0, <<>>)

  defp decode(<<high::4, low::4, rest::binary>>, prefix, acc) do
    case elem(elem(@table, prefix), high) do
      :fault ->
        :error

      cell ->
        acc = push(cell, acc)

        case elem(elem(@table, Bitwise.bsr(cell, 9)), low) do
          :fault -> :error
          cell -> decode(rest, Bitwise.bsr(cell, 9), push(cell, acc))
        end
    end
  end

  defp decode(<<>>, prefix, acc), do: if(elem(@ends, prefix), do: {:ok, acc}, else: :error)

  defp push(cell, acc) when Bitwise.band(cell, 256) == 0, do: acc
  defp push(cell, acc), do: <<acc::binary, cell>>
end
