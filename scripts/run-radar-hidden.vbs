' Starts run-radar.cmd without a console window (used by Windows Task Scheduler at logon)
Set fso = CreateObject("Scripting.FileSystemObject")
dir = fso.GetParentFolderName(WScript.ScriptFullName)
CreateObject("WScript.Shell").Run """" & dir & "\run-radar.cmd""", 0, False
