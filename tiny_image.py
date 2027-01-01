#!/usr/bin/env python3
"""Makes a tiny image that names a commit, as a file like `docker save` writes it. Made up, only to try a signature check. The same commit always gives the same bytes.

  tiny_image.py COMMIT FILE     prints the image's sum. What's in it is the public busybox, 2 MB, and the setting PAPERCLIP_BUILD_COMMIT.
"""
import gzip
import hashlib
import io
import json
import sys
import tarfile
import urllib.request

# busybox 1.37.0-glibc for linux/amd64, its only layer
LAYER = 'c69fcdba014d4b1d4574e7be63ff74b9bc060f0d2ee3c0821ea21ac53bb11ef2'
OCI = 'application/vnd.oci.image.'


def get(address, **headers):
    with urllib.request.urlopen(urllib.request.Request(address, headers=headers), timeout=60) as answer:
        return answer.read()


def make(commit, file):
    token = json.loads(get('https://auth.docker.io/token?service=registry.docker.io&scope=repository:library/busybox:pull'))['token']
    layer = get(f'https://registry-1.docker.io/v2/library/busybox/blobs/sha256:{LAYER}', Authorization=f'Bearer {token}')
    if hashlib.sha256(layer).hexdigest() != LAYER:
        sys.exit('The layer is another one.')
    parts = {}

    def part(data, kind):
        data = data if isinstance(data, bytes) else json.dumps(data, separators=(',', ':')).encode()
        digest = hashlib.sha256(data).hexdigest()
        parts[f'blobs/sha256/{digest}'] = data
        return {'mediaType': OCI + kind, 'digest': f'sha256:{digest}', 'size': len(data)}

    settings = part({'architecture': 'amd64', 'os': 'linux', 'created': '1970-01-01T00:00:00Z', 'config': {'Env': ['PATH=/bin', f'PAPERCLIP_BUILD_COMMIT={commit}'], 'Cmd': ['env']},
                     'rootfs': {'type': 'layers', 'diff_ids': [f'sha256:{hashlib.sha256(gzip.decompress(layer)).hexdigest()}']}, 'history': [{'created': '1970-01-01T00:00:00Z', 'created_by': 'made up'}]}, 'config.v1+json')
    image = part({'schemaVersion': 2, 'mediaType': OCI + 'manifest.v1+json', 'config': settings, 'layers': [part(layer, 'layer.v1.tar+gzip')]}, 'manifest.v1+json')
    index = part({'schemaVersion': 2, 'mediaType': OCI + 'index.v1+json', 'manifests': [{**image, 'platform': {'architecture': 'amd64', 'os': 'linux'}}]}, 'index.v1+json')
    name = f'made-up.invalid/tiny:{commit[:12]}'
    parts |= {'oci-layout': b'{"imageLayoutVersion":"1.0.0"}', 'index.json': json.dumps({'schemaVersion': 2, 'mediaType': OCI + 'index.v1+json', 'manifests': [
        {**index, 'annotations': {'io.containerd.image.name': name, 'org.opencontainers.image.ref.name': commit[:12]}}]}).encode(),
        'manifest.json': json.dumps([{'Config': f"blobs/sha256/{settings['digest'][7:]}", 'RepoTags': [name], 'Layers': [f'blobs/sha256/{LAYER}']}]).encode()}
    with tarfile.open(file, 'w', format=tarfile.USTAR_FORMAT) as tar:
        for path, data in parts.items():
            entry = tarfile.TarInfo(path)
            entry.size = len(data)
            tar.addfile(entry, io.BytesIO(data))
    return index['digest']


if __name__ == '__main__':
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    print(make(*sys.argv[1:]))
