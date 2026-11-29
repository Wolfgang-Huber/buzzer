# Buzzer

Quiz-Show-Buzzer für mehrere Handys: Wer zuerst drückt, gewinnt die Runde.

**Live:** https://wolfgang-huber.github.io/buzzer/

Die Spielleitung vergibt eine feste PIN (4–6 Ziffern). Alle anderen geben dieselbe PIN und einen Namen ein. PIN, Name und Rolle bleiben auf dem Handy gespeichert und verbinden beim nächsten Öffnen automatisch wieder.

Es gibt keinen eigenen Server und kein Konto. Die Handys sprechen über den öffentlichen MQTT-Broker von [shiftr.io](https://shiftr.io/try/) (`wss://public.cloud.shiftr.io`, Port 443, Nutzer `public`). Der Broker leitet jede Nachricht weiter, deshalb klappt es im WLAN und im Mobilfunk, ohne NAT-Lochschlag. WebRTC (etwa PeerJS) wäre direkter, scheitert auf vielen Mobilfunknetzen aber ohne TURN — und einen zuverlässigen, kostenlosen TURN-Dienst ohne Konto gibt es nicht mehr. Fällt shiftr aus, weichen die Handys auf den öffentlichen HiveMQ-Broker aus, danach auf EMQX. Die Spielleitung entscheidet die Reihenfolge nach der Ankunft bei ihr.

Die PIN ist nur der Raumschlüssel: Wer sie kennt, kann beitreten. Nachrichten auf dem öffentlichen Broker sind nicht privat.
