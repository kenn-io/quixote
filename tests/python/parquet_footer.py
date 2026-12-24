"""Edit the footer of a file that pyarrow wrote."""
import io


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


def _replace(path, pages, footer):
    out = io.BytesIO()
    _write_struct(out, footer)
    path.write_bytes(pages + out.getvalue() + len(out.getvalue()).to_bytes(4, "little") + b"PAR1")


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
