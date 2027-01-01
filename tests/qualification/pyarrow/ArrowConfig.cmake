# The Arrow C++ library inside of PyArrow, for the tests that compare with it. So they need nothing that uv.lock does not pin. An
# application takes an Arrow of its own: a package of PyArrow has no promise for C++.
if(NOT TARGET Arrow::arrow_shared)
  execute_process(COMMAND "${Python_EXECUTABLE}" -c
    "import pyarrow as pa; pa.create_library_symlinks(); print(pa.__version__, pa.get_include(), pa.get_library_dirs()[0], sep=';', end='')"
    OUTPUT_VARIABLE _pyarrow COMMAND_ERROR_IS_FATAL ANY)
  list(GET _pyarrow 0 Arrow_VERSION)
  list(GET _pyarrow 1 _pyarrow_include)
  list(GET _pyarrow 2 _pyarrow_libraries)
  foreach(_target Arrow::arrow_shared Parquet::parquet_shared)
    string(REGEX REPLACE "^.*::(.*)_shared$" "${CMAKE_SHARED_LIBRARY_PREFIX}\\1${CMAKE_SHARED_LIBRARY_SUFFIX}" _file ${_target})
    add_library(${_target} SHARED IMPORTED)
    set_target_properties(${_target} PROPERTIES
      IMPORTED_LOCATION "${_pyarrow_libraries}/${_file}" INTERFACE_INCLUDE_DIRECTORIES "${_pyarrow_include}")
  endforeach()
  target_link_libraries(Parquet::parquet_shared INTERFACE Arrow::arrow_shared)
  message(STATUS "Arrow ${Arrow_VERSION} from PyArrow: ${_pyarrow_libraries}")
endif()
