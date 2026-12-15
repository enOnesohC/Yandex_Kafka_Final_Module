#!/usr/bin/env bash
set -euo pipefail

HOST="$1"           # например: kafka-0-1
OUTDIR="${2:-certs}"

cat > "${OUTDIR}/${HOST}.cnf" <<EOF
[req]
distinguished_name = dn
req_extensions     = v3_req
prompt             = no

[dn]
CN = ${HOST}
O  = MyCompany
OU = Kafka
C  = US

[v3_req]
basicConstraints = CA:FALSE
keyUsage         = critical, digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth, clientAuth
subjectAltName   = @alt_names

[alt_names]
DNS.1 = ${HOST}
DNS.2 = localhost
IP.1  = 127.0.0.1
EOF

# 1) Ключ + CSR
openssl req -newkey rsa:2048 -sha256 -nodes \
  -keyout "${OUTDIR}/${HOST}.key" \
  -out    "${OUTDIR}/${HOST}.csr" \
  -config "${OUTDIR}/${HOST}.cnf"

# 2) Подпись у ЦС (первый раз -CAcreateserial, потом -CAserial)
if [[ -f "${OUTDIR}/ca.srl" ]]; then
  SERIAL_FLAG="-CAserial ${OUTDIR}/ca.srl"
else
  SERIAL_FLAG="-CAcreateserial"
fi

openssl x509 -req \
  -in  "${OUTDIR}/${HOST}.csr" \
  -CA  "${OUTDIR}/ca.crt" \
  -CAkey "${OUTDIR}/ca.key" \
  ${SERIAL_FLAG} \
  -out  "${OUTDIR}/${HOST}.crt" \
  -days 3650 -sha256 \
  -extfile "${OUTDIR}/${HOST}.cnf" -extensions v3_req

# 3) PKCS12 keystore (ключ + сертификат + цепочка CA)
openssl pkcs12 -export \
  -in     "${OUTDIR}/${HOST}.crt" \
  -inkey  "${OUTDIR}/${HOST}.key" \
  -certfile "${OUTDIR}/ca.crt" \
  -name   "${HOST}" \
  -out    "${OUTDIR}/${HOST}.keystore.p12" \
  -passout pass:password