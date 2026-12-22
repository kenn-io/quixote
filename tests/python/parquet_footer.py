"""Edit the footer of a file that pyarrow wrote."""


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
