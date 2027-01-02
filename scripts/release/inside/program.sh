#!/bin/sh
# program.sh FILE VERSION: the program quixote out of its archive, as somebody uses it who has neither Python nor a compiler. It works in a new
# folder. Small images have no bash, so this is for a plain sh. EMULATOR runs a program of another processor.
set -eu
folder=$(mktemp -d)
cd "$folder"
tar -xzf "$1"
name=$(basename "$1" .tar.gz)
ls "$name"
quixote() { ${EMULATOR-} "$folder/$name/quixote" "$@"; }
# same WHAT WANTED GOT
same() {
  if [ "$2" != "$3" ]; then echo "FAIL $1: $3"; exit 1; fi
  echo "ok   $1"
}
# ask ARGUMENT...: what the program answers. It must also end well, which a comparison of its output alone would not show.
ask() {
  answer=$(quixote "$@") || { echo "FAIL exit code $? of: quixote $*"; exit 1; }
}
ask --version
same "the version" "quixote $2" "$answer"
ask "COPY (SELECT range AS a, 'shop ' || range % 3 AS b FROM range(1000)) TO 'sales.parquet'"
ask --format csv "SELECT b, count(*) AS n FROM 'sales.parquet' GROUP BY b ORDER BY b"
same "a Parquet file, written and read" "shop 2,333" "$(echo "$answer" | tail -n 1)"
echo "SELECT sum(a) AS s FROM 'sales.parquet'" > total.sql
ask --format jsonl total.sql
same "a file with SQL" '{"s": 499500}' "$answer"
ask --format jsonl < total.sql
same "SQL on the standard input" '{"s": 499500}' "$answer"
code=0
quixote "SELECT nothing" > out.txt 2> error.txt || code=$?
same "the exit code of an error" 1 "$code"
same "an error leaves the output empty" "" "$(cat out.txt)"
same "an error says what is wrong" 1 "$(grep -c "unknown column: nothing" error.txt)"
