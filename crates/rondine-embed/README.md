# rondine-embed

Turns text into vectors inside a [Rondine](https://github.com/aaaristo/rondine) app: about 100 languages, 384
numbers per vector, the same bits on every cloud. Not published yet, vector search comes first.

`scripts/embedding-model.py` in the repository makes the model file from
[multilingual-e5-small](https://huggingface.co/intfloat/multilingual-e5-small) (MIT license, by Liang Wang and
others, ["Multilingual E5 Text Embeddings"](https://arxiv.org/abs/2402.05672)). `tests/tiny.rnem` has random
weights and a small part of that model's vocabulary.
