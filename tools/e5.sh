#!/bin/sh
set -eu
base=https://huggingface.co/intfloat/multilingual-e5-small/resolve/614241f622f53c4eeff9890bdc4f31cfecc418b3/onnx
mkdir -p .models/e5
for file in tokenizer.json model.onnx; do
    dest=".models/e5/$file"
    if [ ! -s "$dest" ]; then
        curl -fsSL --retry 3 "$base/$file" -o "$dest.part"
        mv "$dest.part" "$dest"
    fi
done
sha256sum -c <<'HASH'
ca456c06b3a9505ddfd9131408916dd79290368331e7d76bb621f1cba6bc8665  .models/e5/model.onnx
0b44a9d7b51c3c62626640cda0e2c2f70fdacdc25bbbd68038369d14ebdf4c39  .models/e5/tokenizer.json
HASH
