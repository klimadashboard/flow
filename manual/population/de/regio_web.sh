#!/bin/bash
# usage: regio_web.sh CODE FROM TO OUTFILE  (anonymous web flow on regionalstatistik.de)
CODE=$1; FROM=$2; TO=$3; OUT=$4
U=https://www.regionalstatistik.de:443/genesis/online
T=$(mktemp -d); echo tmp=$T; CJ=$T/cj
curl -sL -m 60 -c $CJ -b $CJ "$U?operation=table&code=$CODE&bypass=true&levelindex=0&levelid=1" -o $T/a.html
LID=$(grep -aoE 'name="levelid" value="[0-9]+"' $T/a.html | head -1 | grep -oE '[0-9]+')
curl -sL -m 60 -c $CJ -b $CJ -G "$U" --data-urlencode "operation=abruftabelleBearbeiten" --data-urlencode "levelindex=0" --data-urlencode "levelid=$LID" --data-urlencode "auswahloperation=abruftabelleAuspraegungAuswaehlen" --data-urlencode "auswahlverzeichnis=ordnungsstruktur" --data-urlencode "auswahlziel=werteabruf" --data-urlencode "code=$CODE" --data-urlencode "auswahltext=" --data-urlencode 'auspraegungen$$$3=Zeit auswählen' -o $T/b.html
LID=$(grep -aoE 'name="levelid" value="[0-9]+"' $T/b.html | head -1 | grep -oE '[0-9]+')
curl -sL -m 60 -c $CJ -b $CJ "$U" --data-urlencode "levelindex=1" --data-urlencode "levelid=$LID" --data-urlencode "operation=abruftabelleAuspraegungAuswaehlen" --data-urlencode "auswahlziel=werteabruf" --data-urlencode "ziauswahl=zeitspannen" --data-urlencode "ZI_VON=$FROM" --data-urlencode "ZI_BIS=$TO" --data-urlencode "auspraegungenWaehlen=übernehmen" -o $T/c.html
LID=$(grep -aoE 'name="levelid" value="[0-9]+"' $T/c.html | head -1 | grep -oE '[0-9]+')
curl -sSL -m 900 -c $CJ -b $CJ -G "$U" --data-urlencode "operation=abruftabelleBearbeiten" --data-urlencode "levelindex=0" --data-urlencode "levelid=$LID" --data-urlencode "auswahloperation=abruftabelleAuspraegungAuswaehlen" --data-urlencode "auswahlverzeichnis=ordnungsstruktur" --data-urlencode "auswahlziel=werteabruf" --data-urlencode "code=$CODE" --data-urlencode "auswahltext=" --data-urlencode "werteabruf=starten" -o $T/d.html
RL=$(grep -aoE 'ergebnistabelleDownload&amp;levelindex=[0-9]+&amp;levelid=[0-9]+&amp;option=ffcsv' $T/d.html | head -1 | sed 's/&amp;/\&/g')
if [ -z "$RL" ]; then echo "FAIL $CODE $FROM-$TO: $(sed 's/<[^>]*>/ /g' $T/d.html | tr -s ' \n' | grep -oE 'Die Tabelle enthält [0-9]+ Werte[^.]*\.[^.]*' | head -1)"; exit 1; fi
curl -sL -m 600 -c $CJ -b $CJ "$U?operation=$RL" | iconv -f latin1 -t utf-8 > "$OUT"
echo "OK $CODE $FROM-$TO -> $OUT rows=$(wc -l < "$OUT") years=$(cut -d';' -f5 "$OUT" | grep -E '^[0-9]{4}' | cut -c1-4 | sort -u | tr '\n' ' ')"
rm -rf $T
