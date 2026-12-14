; AutoBridge Win — regole firewall per la rete ENET dell'auto.
; La rete dell'auto è "non identificata" (profilo Pubblico): senza queste
; regole Windows scarterebbe le richieste DHCP e le risposte della centralina.
; (Il daemon le ricrea comunque a ogni avvio: qui servono dall'installazione.)

!macro NSIS_HOOK_POSTINSTALL
  nsExec::Exec 'netsh advfirewall firewall delete rule name="AutoBridge ENET"'
  nsExec::Exec 'netsh advfirewall firewall add rule name="AutoBridge ENET" dir=in action=allow protocol=UDP localport=67 profile=any enable=yes'
  nsExec::Exec 'netsh advfirewall firewall add rule name="AutoBridge ENET" dir=in action=allow remoteip=10.42.0.0/24 profile=any enable=yes'
!macroend

!macro NSIS_HOOK_PREUNINSTALL
  nsExec::Exec 'taskkill /F /IM enet_dhcpd.exe'
  nsExec::Exec 'netsh advfirewall firewall delete rule name="AutoBridge ENET"'
!macroend
