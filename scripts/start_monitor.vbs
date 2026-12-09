' 100% Zero-Flash Silent Launcher (monitor only, skips auto-launching Antigravity).
Set fso = CreateObject("Scripting.FileSystemObject")
Set sh  = CreateObject("WScript.Shell")

scriptDir = fso.GetParentFolderName(WScript.ScriptFullName)
rootDir   = fso.GetParentFolderName(scriptDir)
appPy     = rootDir & "\app.py"

Function FindPythonW()
    Dim pathEnv, dirs, d, cand, extras, p
    pathEnv = sh.ExpandEnvironmentStrings("%PATH%")
    dirs = Split(pathEnv, ";")
    For Each d In dirs
        d = Trim(Replace(d, """", ""))
        If Len(d) > 0 Then
            cand = fso.BuildPath(d, "pythonw.exe")
            If fso.FileExists(cand) Then
                FindPythonW = cand
                Exit Function
            End If
        End If
    Next

    extras = Array( _
        sh.ExpandEnvironmentStrings("%LOCALAPPDATA%\Programs\Python\Python313\pythonw.exe"), _
        sh.ExpandEnvironmentStrings("%LOCALAPPDATA%\Programs\Python\Python312\pythonw.exe"), _
        sh.ExpandEnvironmentStrings("%LOCALAPPDATA%\Programs\Python\Python311\pythonw.exe"), _
        sh.ExpandEnvironmentStrings("%USERPROFILE%\miniconda3\pythonw.exe"), _
        sh.ExpandEnvironmentStrings("%USERPROFILE%\anaconda3\pythonw.exe"), _
        sh.ExpandEnvironmentStrings("%WINDIR%\pyw.exe") _
    )
    For Each p In extras
        If fso.FileExists(p) Then
            FindPythonW = p
            Exit Function
        End If
    Next
    FindPythonW = "pythonw.exe"
End Function

pyw = FindPythonW()
sh.CurrentDirectory = rootDir
sh.Run """" & pyw & """ """ & appPy & """ --no-launch-antigravity", 0, False
