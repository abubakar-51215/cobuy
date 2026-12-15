@echo off
REM Run as Administrator on Abubakar's Master Laptop to allow TCP port 5000 for CoBuy workers
netsh advfirewall firewall delete rule name="CoBuy Master TCP 5000" >nul 2>&1
netsh advfirewall firewall add rule name="CoBuy Master TCP 5000" dir=in action=allow protocol=TCP localport=5000
echo Firewall rule added: TCP port 5000 inbound allowed for CoBuy Master.
pause
