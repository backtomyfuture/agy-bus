# Charm VHS tape for recording a real terminal GIF of agy-bus
# Usage: brew install vhs && vhs assets/demo.tape

Output assets/demo-terminal.gif

Set Shell "bash"
Set FontSize 14
Set Width 1000
Set Height 520
Set Theme "TokyoNight"
Set Padding 20
Set TypingSpeed 35ms

Type "# 1. Check agy-bus health and MCP command"
Enter
Sleep 400ms
Type "agy-bus doctor"
Enter
Sleep 2s

Type "# 2. View background Worker status and recent tasks"
Enter
Sleep 400ms
Type "agy-bus status --limit 5"
Enter
Sleep 2.5s
