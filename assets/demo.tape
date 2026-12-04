# Charm VHS tape for recording a real terminal GIF of agy-bus (macOS v0.3.0)
# Usage: brew install vhs && vhs assets/demo.tape

Output assets/demo-terminal.gif

Set Shell "bash"
Set FontSize 14
Set Width 1000
Set Height 520
Set Theme "TokyoNight"
Set Padding 20
Set TypingSpeed 35ms

Type "# 1. Check agy-bus health, PATH, Skill sync, and MCP command"
Enter
Sleep 400ms
Type "agy-bus doctor"
Enter
Sleep 2s

Type "# 2. View background Worker status, recent tasks, and durations"
Enter
Sleep 400ms
Type "agy-bus status --limit 5"
Enter
Sleep 2.5s

Type "# 3. Preview retention cleanup without deleting"
Enter
Sleep 400ms
Type "agy-bus clean --dry-run"
Enter
Sleep 2s
