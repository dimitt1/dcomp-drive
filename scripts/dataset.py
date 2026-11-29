"""Gera arquivos de teste e registra tamanho e SHA-256 em manifesto JSON."""

import argparse
import hashlib
import json
from pathlib import Path
import random


KIB = 1024
MIB = KIB * KIB
SIZES = {
    "pequenos": (KIB, 32 * KIB, 100 * KIB),
    "medios": (MIB, 4 * MIB, 10 * MIB),
    "grandes": (100 * MIB, 256 * MIB, 1024 * MIB),
}


def write_file(path, size, seed):
    rng = random.Random(seed)
    digest = hashlib.sha256()
    with path.open("xb") as output:
        remaining = size
        while remaining:
            chunk = rng.randbytes(min(remaining, MIB))
            output.write(chunk)
            digest.update(chunk)
            remaining -= len(chunk)
    return digest.hexdigest()


def generate(directory: Path, sizes: dict, count: int = 1, seed: int = 20261129):
    directory.mkdir(parents=True, exist_ok=False)
    records = []
    for group, group_sizes in sizes.items():
        folder = directory / group
        folder.mkdir()
        for size in group_sizes:
            for i in range(count):
                path = folder / f"{size}-{i}.bin"
                digest = write_file(path, size, f"{seed}/{group}/{size}/{i}")
                records.append({"classe": group, "arquivo": path.relative_to(directory).as_posix(),
                                "bytes": size, "sha256": digest, "semente": seed})
    (directory / "manifesto.json").write_text(json.dumps(records, indent=2), encoding="utf-8")
    return records


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destino", type=Path, help="Diretório novo para os arquivos e o manifesto.")
    parser.add_argument("--quantidade", type=int, default=1, help="Arquivos por tamanho.")
    parser.add_argument("--semente", type=int, default=20261129)
    args = parser.parse_args()
    if args.quantidade < 1:
        parser.error("A quantidade precisa ser positiva.")
    generate(args.destino, SIZES, args.quantidade, args.semente)
