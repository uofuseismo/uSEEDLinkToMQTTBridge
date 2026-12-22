mosquitto_pub -h wyoming-agg-node.azure-devices.net \
  -p 8883 -i uuss-rm106 \
  -u "wyoming-agg-node.azure-devices.net/uuss-rm106/?api-version=2021-04-12" \
  --cert ./iot-certs/devices/uuss-rm106/uuss-rm106.pem \
  --key ./iot-certs/devices/uuss-rm106/uuss-rm106.key \
  --tls-use-os-certs \
  -t "devices/uuss-rm106/messages/events/" -m '{"t":1}' -d
