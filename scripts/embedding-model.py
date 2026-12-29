#!/usr/bin/env python3
"""Converts multilingual-e5-small (MIT, https://huggingface.co/intfloat/multilingual-e5-small) to the file
that the crate rondine-embed reads. Needs numpy.

    scripts/embedding-model.py <folder with config.json, tokenizer.json, model.safetensors> <output>
"""
import base64, json, struct, sys
import numpy as np

source, output = sys.argv[1:]
config = json.load(open(f"{source}/config.json"))
tokenizer = json.load(open(f"{source}/tokenizer.json"))

with open(f"{source}/model.safetensors", "rb") as f:
    entries = json.loads(f.read(struct.unpack("<Q", f.read(8))[0]))
    start = f.tell()
    def tensor(name):
        e = entries.get(name) or entries["bert." + name]
        assert e["dtype"] == "F32", (name, e["dtype"])
        a, b = e["data_offsets"]
        f.seek(start + a)
        return np.frombuffer(f.read(b - a), "<f4").reshape(e["shape"])

    floats = lambda a: np.ascontiguousarray(a, "<f4").tobytes()
    def rows(w):
        """Every row in bytes, with a scale of its own."""
        scale = np.maximum(np.abs(w).max(axis=1), 1e-30).astype("<f4") / np.float32(127)
        return scale, np.clip(np.rint(w / scale[:, None]), -127, 127).astype("i1")
    def linear(name):
        scale, values = rows(tensor(name + ".weight"))
        return floats(scale) + floats(tensor(name + ".bias")) + values.tobytes()
    norm = lambda name: floats(tensor(name + ".weight")) + floats(tensor(name + ".bias"))

    normalizer = next(n for n in tokenizer["normalizer"]["normalizers"] if n["type"] == "Precompiled")
    charsmap = base64.b64decode(normalizer["precompiled_charsmap"])
    size = struct.unpack("<I", charsmap[:4])[0]
    trie, texts = charsmap[4 : 4 + size], charsmap[4 + size :]

    special = {t["id"] for t in tokenizer["added_tokens"]}
    pieces = sorted((p.encode(), i, s) for i, (p, s) in enumerate(tokenizer["model"]["vocab"]) if i not in special)
    text = b"".join(p for p, _, _ in pieces)

    body = trie + texts + text + struct.pack("<I", len(pieces))
    body += np.cumsum([len(p) for p, _, _ in pieces]).astype("<u4").tobytes()
    body += np.array([i for _, i, _ in pieces], "<u4").tobytes() + np.array([s for _, _, s in pieces], "<f4").tobytes()
    body += floats(tensor("embeddings.position_embeddings.weight") + tensor("embeddings.token_type_embeddings.weight")[0])
    body += norm("embeddings.LayerNorm")
    for n in range(config["num_hidden_layers"]):
        layer = f"encoder.layer.{n}."
        body += b"".join(linear(layer + "attention." + x) for x in ("self.query", "self.key", "self.value", "output.dense"))
        body += norm(layer + "attention.output.LayerNorm")
        body += linear(layer + "intermediate.dense") + linear(layer + "output.dense") + norm(layer + "output.LayerNorm")

    scale, values = rows(tensor("embeddings.word_embeddings.weight"))
    words = np.concatenate([scale.view("u1").reshape(-1, 4), values.view("u1")], axis=1)
    header = b"RNEM" + struct.pack("<11I", 1, len(words), config["hidden_size"], config["num_hidden_layers"],
        config["num_attention_heads"], config["intermediate_size"], config["max_position_embeddings"],
        len(trie), len(texts), len(text), 48 + len(body))
    with open(output, "wb") as out:
        out.write(header + body + words.tobytes())
    print(f"{output}: {(48 + len(body)) / 1e6:.1f} MB and {words.size / 1e6:.1f} MB of words")
