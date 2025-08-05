import os
import sys
import requests
from zipfile import ZipFile

def download_zip_file(url, output_dir):
    response = requests.get(url, stream=True)
    os.makedirs(output_dir, exist_ok=True)

    if response.status_code == 200:
        zip_path = os.path.join(output_dir, "downloaded.zip")
        with open(zip_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=128):
                f.write(chunk)
        return zip_path
    else:
        raise Exception(f"Failed to download file from {url}")

def extract_zip_file(zip_file, output_dir):
    with ZipFile(zip_file, 'r') as zip_ref:
        zip_ref.extractall(output_dir)
    os.remove(zip_file)

def fix_json_file(json_file_path):
    import json
    with open(json_file_path, 'r') as f:
        data = json.load(f)

    output_file = json_file_path.replace('.json', '_fixed.json')
    with open(output_file, 'w') as f:
        for key, value in data.items():
            json.dump({key: value}, f)
            f.write('\n')

    os.remove(json_file_path)

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Error: Please provide output directory path")
        sys.exit(1)

    EXTRACT_PATH = sys.argv[1]
    KAGGLE_URL = "https://storage.googleapis.com/kaggle-data-sets/1993933/3294812/bundle/archive.zip?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Credential=gcp-kaggle-com%40kaggle-161607.iam.gserviceaccount.com%2F20250715%2Fauto%2Fstorage%2Fgoog4_request&X-Goog-Date=20250715T013526Z&X-Goog-Expires=259200&X-Goog-SignedHeaders=host&X-Goog-Signature=92320078d319cf51455beedb4a3f7753a486db68423b6a3dedc19df2a5aae8e6b2ddd609b4fe044355f2d2964cf0e02199610242059d129e02d13ca3dc04097dea7d37218586b220e726fd97425e79254b0439e53d44213db61eb2080c2dbbc730d4309e29427bb429f53abe064c2b95fcd936d17e51c928dff01242efa07a38764aef9cf408196af24e595bc1e18582c40e2dc9c1b2cd90543fae9efa5bd43a0dd5099c8d82efa803c0ec22257b192f24cbce2e3d78681f8d764d8df07b3c84e413364afd0b8bb8e9a1dc9292a4cf3e7a34ca3aabb39d42f5c9e4e53e52ff1f8db2ef7068361cc6b63bcba4d8a47dade354d605d04dfb3e5106cffa9f868bc8"

    try:
        zip_file = download_zip_file(KAGGLE_URL, EXTRACT_PATH)
        extract_zip_file(zip_file, EXTRACT_PATH)
        fix_json_file(os.path.join(EXTRACT_PATH, "mpd.slice.0-999.json"))
    except Exception as e:
        print("Error:", e)