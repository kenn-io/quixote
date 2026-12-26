"""Edit the footer or the pages of a file that pyarrow wrote."""
import io
import struct

import pyarrow as pa


def set_codec(path, column, codec):
    """Change the declared codec of an LZ4_RAW column in every row group.

    pyarrow cannot write a codec that Quixote rejects.
    """
    data = path.read_bytes()
    end = len(data) - 8 - int.from_bytes(data[-8:-4], "little")
    # Compact Thrift for path_in_schema (a list with one string), then the header of the codec field.
    field = b"\x19\x18" + bytes([len(column)]) + column.encode() + b"\x15"
    footer = data[end:]
    assert field + b"\x0e" in footer  # LZ4_RAW is 7, zigzag encoded.
    path.write_bytes(data[:end] + footer.replace(field + b"\x0e", field + bytes([2 * codec])))


# Field numbers in the Parquet format's Statistics.
OLD_MAX, OLD_MIN, NULL_COUNT, MAX, MIN, MAX_EXACT, MIN_EXACT = 1, 2, 3, 5, 6, 7, 8


def edit_statistics(path, column, change, column_orders=True):
    """Call change(statistics, row group) for each chunk of a top-level column.

    The statistics are a dictionary from field number to value, where a string is
    bytes. Without column_orders the file does not say how its bounds are ordered,
    like files from before that field existed.
    """
    data = path.read_bytes()
    end = len(data) - 8 - int.from_bytes(data[-8:-4], "little")
    footer = _read_struct(io.BytesIO(data[end:-8]))
    for index, group in enumerate(footer[4][1][1]):
        for chunk in group[1][1][1]:
            meta = chunk[3][1]
            if meta[3][1][1] == [column.encode()]:
                statistics = {number: value for number, (_, value) in meta[12][1].items()}
                change(statistics, index)
                meta[12] = (12, {number: _field(value) for number, value in sorted(statistics.items())})
    if not column_orders:
        del footer[7]
    _replace(path, data[:end], footer)


def converted_types(path):
    """The old annotation of each column as the footer has it, or None. pyarrow shows one of its own for files without."""
    data = path.read_bytes()
    end = len(data) - 8 - int.from_bytes(data[-8:-4], "little")
    footer = _read_struct(io.BytesIO(data[end:-8]))
    return [element[6][1] if 6 in element else None for element in footer[2][1][1] if 1 in element]


def keep_only_old_annotations(path):
    """Take away what a reader from before the logical types does not know."""
    data = path.read_bytes()
    end = len(data) - 8 - int.from_bytes(data[-8:-4], "little")
    footer = _read_struct(io.BytesIO(data[end:-8]))
    for element in footer[2][1][1]:
        element.pop(10, None)
    footer.pop(5, None)  # The metadata, where Arrow keeps its own schema.
    _replace(path, data[:end], footer)


def declare_precision(path, column, precision):
    """Change how many digits a decimal column says that it has, and leave its values alone."""
    data = path.read_bytes()
    end = len(data) - 8 - int.from_bytes(data[-8:-4], "little")
    footer = _read_struct(io.BytesIO(data[end:-8]))
    for element in footer[2][1][1]:
        if element.get(4) == (8, column.encode()):
            element[8] = (5, precision)
            element[10][1][5][1][2] = (5, precision)
    footer.pop(5, None)  # The metadata, where Arrow keeps its own schema.
    _replace(path, data[:end], footer)


def annotate_time(path, column, converted=None, unit=None, utc=True, of_day=False):
    """Declare an integer column to be a timestamp or a time of day: with the old annotation, a unit in the new one, or both."""
    data = path.read_bytes()
    end = len(data) - 8 - int.from_bytes(data[-8:-4], "little")
    footer = _read_struct(io.BytesIO(data[end:-8]))
    for element in footer[2][1][1]:
        if element.get(4) == (8, column.encode()):
            if converted:
                element[6] = (5, {"ms": 9, "us": 10}[converted] - 2 * of_day)
            if unit:
                timestamp = {1: _field(utc), 2: (12, {{"ms": 1, "us": 2, "ns": 3}[unit]: (12, {})})}
                element[10] = (12, {7 if of_day else 8: (12, timestamp)})
    footer.pop(5, None)  # The metadata, where Arrow keeps its own schema.
    _replace(path, data[:end], footer)


def declare_type(path, column, length=None, converted=None, logical=None):
    """Change what the footer says about the type of a column: its length in bytes, and the numbers of its old and new annotation."""
    data = path.read_bytes()
    end = len(data) - 8 - int.from_bytes(data[-8:-4], "little")
    footer = _read_struct(io.BytesIO(data[end:-8]))
    for element in footer[2][1][1]:
        if element.get(4) == (8, column.encode()):
            changes = {2: length is not None and (5, length), 6: converted and (5, converted), 10: logical and (12, {logical: (12, {})})}
            element.update({number: field for number, field in changes.items() if field})
    footer.pop(5, None)  # The metadata, where Arrow keeps its own schema.
    _replace(path, data[:end], footer)


def declare_int96(path):
    """Turn the columns of pa.binary(12) into INT96, also those inside of lists and structs. The bytes stay as they are."""
    data = path.read_bytes()
    end = len(data) - 8 - int.from_bytes(data[-8:-4], "little")
    footer = _read_struct(io.BytesIO(data[end:-8]))
    changed = [element.update({1: (5, 3)}) for element in footer[2][1][1] if element.get(1) == (5, 7) and element.pop(2) == (5, 12)]
    for group in footer[4][1][1]:
        for chunk in group[1][1][1]:
            if chunk[3][1][1] == (5, 7):
                chunk[3][1][1] = (5, 3)
    assert changed
    footer.pop(5, None)  # The metadata, where Arrow keeps its own schema.
    _replace(path, data[:end], footer)


def _replace(path, pages, footer):
    out = io.BytesIO()
    _write_struct(out, footer)
    path.write_bytes(pages + out.getvalue() + len(out.getvalue()).to_bytes(4, "little") + b"PAR1")


CODECS = {None: 0, "snappy": 1, "zstd": 6}


def replace_pages(path, chunks, codec=None):
    """Replace the pages of the only row group.

    Each chunk is a list of pages from data_page or dictionary_page, made with the same codec.
    """
    data = path.read_bytes()
    end = len(data) - 8 - int.from_bytes(data[-8:-4], "little")
    footer = _read_struct(io.BytesIO(data[end:-8]))
    (group,) = footer[4][1][1]
    out = io.BytesIO(b"PAR1")
    out.seek(4)
    for chunk, pages in zip(group[1][1][1], chunks, strict=True):
        start = out.tell()
        for page, _ in pages:
            out.write(page)
        meta = {number: field for number, field in chunk[3][1].items() if number <= 3}
        size = out.tell() - start
        meta |= {4: (5, CODECS[codec]), 5: (6, sum(count for _, count in pages)), 6: (6, size), 7: (6, size), 9: (6, start)}
        chunk.clear()
        chunk.update({2: (6, 0), 3: (12, meta)})
    end = out.tell()
    _write_struct(out, footer)
    size = out.tell() - end
    path.write_bytes(out.getvalue() + size.to_bytes(4, "little") + b"PAR1")


def data_page(repetitions, definitions, values, max_repetition, max_definition, version="1.0", encoding=0,
              packed=False, codec=None, count=None, rows=None, nulls=None, size=None, extra_levels=b""):
    """A page with these levels and encoded values, and its number of values.

    `packed` uses the old level encoding. The other arguments make a page wrong:
    count, rows, nulls and size (without compression) replace what the header says.
    """
    count = len(definitions) if count is None else count
    levels = [b"" if not most else _packed_levels(values_, most) if packed else _run_levels(values_, most) + extra_levels
              for values_, most in ((repetitions, max_repetition), (definitions, max_definition))]
    if version == "2.0":
        rows = repetitions.count(0) if rows is None else rows
        nulls = sum(level < max_definition for level in definitions) if nulls is None else nulls
        body = b"".join(levels)
        whole = len(body) + len(values)
        body += _compress(values, codec)
        kind = 3, 8, {1: (5, count), 2: (5, nulls), 3: (5, rows), 4: (5, encoding), 5: (5, len(levels[1])),
                      6: (5, len(levels[0])), 7: _field(codec is not None)}
    else:
        body = b"".join(level if packed or not most else struct.pack("<I", len(level)) + level
                        for level, most in zip(levels, (max_repetition, max_definition))) + values
        whole, body = len(body), _compress(body, codec)
        kind = 0, 5, {1: (5, count), 2: (5, encoding), 3: (5, 4 if packed else 3), 4: (5, 4 if packed else 3)}
    return _page(*kind, whole if size is None else size, body), count


def dictionary_page(entries, count, codec=None):
    """A page of PLAIN dictionary entries. It adds nothing to the values of its chunk."""
    return _page(2, 7, {1: (5, count), 2: (5, 0)}, len(entries), _compress(entries, codec)), 0


def _page(kind, number, header, size, body):
    out = io.BytesIO()
    _write_struct(out, {1: (5, kind), 2: (5, size), 3: (5, len(body)), number: (12, header)})
    return out.getvalue() + body


def _compress(data, codec):
    return data if codec is None else pa.compress(data, codec, asbytes=True)


def _run_levels(levels, most):
    out = io.BytesIO()
    start = 0
    for index in range(1, len(levels) + 1):
        if index == len(levels) or levels[index] != levels[start]:
            _write_varint(out, index - start << 1)
            out.write(levels[start].to_bytes((most.bit_length() + 7) // 8, "little"))
            start = index
    return out.getvalue()


def _packed_levels(levels, most):
    bits = "".join(f"{level:0{most.bit_length()}b}" for level in levels)
    return bytes(int(bits[i:i + 8].ljust(8, "0"), 2) for i in range(0, len(bits), 8))


def _field(value):
    if isinstance(value, bool):
        return (1 if value else 2), value
    return (6, value) if isinstance(value, int) else (8, value)


# Compact Thrift. A struct is a dictionary from field number to (type, value), a
# list is (element type, values).
def _read_varint(stream):
    value = shift = 0
    while True:
        byte = stream.read(1)[0]
        value |= (byte & 127) << shift
        shift += 7
        if byte < 128:
            return value


def _read_struct(stream):
    fields, number = {}, 0
    while header := stream.read(1)[0]:
        kind = header & 15
        number = number + (header >> 4) if header >> 4 else _unzigzag(_read_varint(stream))
        fields[number] = kind, _read_value(stream, kind)
    return fields


def _read_value(stream, kind):
    if kind in (1, 2):
        return kind == 1
    if kind == 3:
        return stream.read(1)[0]
    if kind in (4, 5, 6):
        return _unzigzag(_read_varint(stream))
    if kind == 7:
        return stream.read(8)
    if kind == 8:
        return stream.read(_read_varint(stream))
    if kind == 9:
        header = stream.read(1)[0]
        size = header >> 4 if header >> 4 != 15 else _read_varint(stream)
        element = header & 15
        # Unlike a field, a list stores a Boolean as a byte.
        return element, [_read_value(stream, 3 if element in (1, 2) else element) for _ in range(size)]
    assert kind == 12, kind
    return _read_struct(stream)


def _unzigzag(value):
    return value >> 1 ^ -(value & 1)


def _write_varint(out, value):
    while value > 127:
        out.write(bytes([value & 127 | 128]))
        value >>= 7
    out.write(bytes([value]))


def _write_struct(out, fields):
    last = 0
    for number, (kind, value) in sorted(fields.items()):
        if 0 < number - last < 16:
            out.write(bytes([number - last << 4 | kind]))
        else:
            out.write(bytes([kind]))
            _write_varint(out, number << 1)
        last = number
        if kind not in (1, 2):
            _write_value(out, kind, value)
    out.write(b"\0")


def _write_value(out, kind, value):
    if kind == 3:
        out.write(bytes([value]))
    elif kind in (4, 5, 6):
        _write_varint(out, value << 1 ^ value >> 63)
    elif kind == 7:
        out.write(value)
    elif kind == 8:
        _write_varint(out, len(value))
        out.write(value)
    elif kind == 9:
        element, values = value
        out.write(bytes([min(len(values), 15) << 4 | element]))
        if len(values) > 14:
            _write_varint(out, len(values))
        for item in values:
            _write_value(out, 3 if element in (1, 2) else element, item)
    else:
        _write_struct(out, value)
