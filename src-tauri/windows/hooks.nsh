; AutoBridge Win — regole firewall (l'installer gira come Amministratore).
; La rete dell'auto è "non identificata" (profilo Pubblico): senza regole
; Windows scarterebbe DHCP e risposte della centralina.
; - rimuove eventuali BLOCCHI creati dal popup "Annulla" sui nostri programmi;
; - consente app e servizio ENET (ingresso/uscita, tutti i profili);
; - DHCP (UDP 67) e tutto il traffico dalla subnet dell'auto 10.42.0.0/24.
; (Il servizio ENET ricrea le regole di rete a ogni avvio.)

!macro NSIS_HOOK_POSTINSTALL
  nsExec::Exec 'netsh advfirewall firewall delete rule name=all program="$INSTDIR\${MAINBINARYNAME}.exe"'
  nsExec::Exec 'netsh advfirewall firewall delete rule name=all program="$INSTDIR\resources\enet_dhcpd.exe"'
  nsExec::Exec 'netsh advfirewall firewall delete rule name="AutoBridge ENET"'
  nsExec::Exec 'netsh advfirewall firewall add rule name="AutoBridge ENET" dir=in action=allow program="$INSTDIR\${MAINBINARYNAME}.exe" profile=any enable=yes'
  nsExec::Exec 'netsh advfirewall firewall add rule name="AutoBridge ENET" dir=out action=allow program="$INSTDIR\${MAINBINARYNAME}.exe" profile=any enable=yes'
  nsExec::Exec 'netsh advfirewall firewall add rule name="AutoBridge ENET" dir=in action=allow program="$INSTDIR\resources\enet_dhcpd.exe" profile=any enable=yes'
  nsExec::Exec 'netsh advfirewall firewall add rule name="AutoBridge ENET" dir=out action=allow program="$INSTDIR\resources\enet_dhcpd.exe" profile=any enable=yes'
  nsExec::Exec 'netsh advfirewall firewall add rule name="AutoBridge ENET" dir=in action=allow protocol=UDP localport=67 profile=any enable=yes'
  nsExec::Exec 'netsh advfirewall firewall add rule name="AutoBridge ENET" dir=in action=allow remoteip=10.42.0.0/24 profile=any enable=yes'
!macroend

!macro NSIS_HOOK_PREUNINSTALL
  nsExec::Exec 'taskkill /F /IM enet_dhcpd.exe'
  nsExec::Exec 'netsh advfirewall firewall delete rule name="AutoBridge ENET"'
!macroend
