param([string]$script)
# helper to run one script of the project on this Windows machine
$env:HADOOP_HOME="C:\Users\CG\hadoop_empty"
$env:NOFS_JAR="C:/Users/CG/nofs/nofs.jar"
$env:JAVA_HOME=(Get-ChildItem "$env:USERPROFILE\tools\jdk\*" -Directory).FullName
$env:PATH="$env:JAVA_HOME\bin;$env:PATH"
$env:PYTHONPATH=(Get-Location).Path
$env:PYSPARK_PYTHON="C:\Users\CG\sparkenv\Scripts\python.exe"
New-Item -ItemType Directory -Force logs | Out-Null
$name=[IO.Path]::GetFileNameWithoutExtension($script)
cmd /c "C:\Users\CG\sparkenv\Scripts\python.exe $script > logs\$name.raw 2>&1"
Get-Content "logs\$name.raw" | Where-Object { $_ -notmatch "^\s+at |^\s+\.\.\. |ERROR|^Caused|^org\.apache|WARN|^\[Stage|Ivy Default|^\s*$|^Driver stacktrace|^SUCCESS: The process" } | Set-Content "logs\$name.log"

