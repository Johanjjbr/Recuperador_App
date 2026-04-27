[Setup]
AppName=MultiChain Recovery
AppVersion=1.0
DefaultDirName={pf}\MultiChainRecovery
DefaultGroupName=MultiChain Recovery
OutputDir=installer_output
OutputBaseFilename=MultiChain_Installer
Compression=lzma
SolidCompression=yes

[Files]
Source: "dist\app_multichain\*"; DestDir: "{app}"; Flags: recursesubdirs
[Icons]
Name: "{group}\MultiChain Recovery"; Filename: "{app}\app_multichain.exe"
Name: "{commondesktop}\MultiChain Recovery"; Filename: "{app}\app_multichain.exe"

[Run]
Filename: "{app}\app_multichain.exe"; Description: "Ejecutar MultiChain Recovery"; Flags: nowait postinstall skipifsilent