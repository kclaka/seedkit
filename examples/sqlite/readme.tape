# Run from the repo root with SeedKit, SQLite, VHS 2, FFmpeg and Fira Code.
# vhs examples/sqlite/readme.tape
Output examples/sqlite/demo.gif
Require seedkit
Require sqlite3
Set Shell bash
Set FontFamily "Fira Code"
Set FontSize 25
Set LineHeight 1.12
Set Columns 56
Set Rows 16
Set Padding 28
Set WindowBar Colorful
Set CursorBlink false
Set Framerate 16
Set TypingSpeed 32ms
Set Theme { "name": "SeedKit", "background": "#111c19", "foreground": "#edf6f2", "cursor": "#60d7a4", "green": "#63ddaa", "brightGreen": "#63ddaa", "yellow": "#ffb63e", "cyan": "#77d9cd", "blue": "#92c4ef", "black": "#111c19", "white": "#edf6f2" }

Hide
Type@0 "set -eo pipefail"
Enter
# Pipe through cat to suppress interactive progress bars in the recording.
Type@0 'seedkit() { command seedkit "$@" 2>&1 | cat; }'
Enter
Type@0 'work=$(mktemp -d) && cp examples/sqlite/*.sql "$work/" && cd "$work"'
Enter
Type@0 'export DATABASE_URL=sqlite://shop.db'
Enter
Type@0 `trap 'printf "\033[0m"' DEBUG`
Enter
Type@0 "PS1='\[\e[1;32m\]❯\[\e[0;33m\] '"
Enter
Sleep 400ms
Ctrl+L
Type@0 "sqlite3 -echo shop.db < schema.sql"
Enter
Wait+Screen /total BETWEEN/
Sleep 200ms
Show
Sleep 1900ms
Type "seedkit plan --rows 500 --seed 42"
Enter
Wait+Screen /user_id -> users.id/
Sleep 2500ms
Ctrl+L
Type "seedkit generate --rows 500 --seed 42 -o direct"
Enter
Wait+Screen /Lock file written/
Sleep 1200ms
Type "sqlite3 shop.db < orders.sql"
Enter
Wait+Screen /shipped/
Sleep 2300ms
Type "seedkit check"
Enter
Wait+Screen /No schema drift/
Sleep 3s
