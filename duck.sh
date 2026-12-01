#!/bin/sh
echo url="https://www.duckdns.org/update?domains=grzyb-online&token=<twoj token tutaj>&ip=" | curl -s -o ~/duckdns/duck.log -K -
