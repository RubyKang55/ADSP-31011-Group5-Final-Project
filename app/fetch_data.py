"""Start-up step of the Cloud Run dashboard: download the newest dashboard extract from the lakehouse bucket.

The image already contains a copy of the extract (taken when it was deployed), so the app always starts. If the
service account can read gs://<SEC_DATA_BUCKET>/lakehouse/serving/app_v1, this replaces that copy with the newest one,
which Ellena's daily workflow rewrites every weekday morning. Any failure (no permission, network) keeps the baked-in
copy and is only printed, so a bucket problem never takes the dashboard down.

    SEC_DATA_BUCKET=sec-fin-lakehouse-g5-lake python app/fetch_data.py
"""
import os
import shutil
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
PREFIX = 'lakehouse/serving/app_v1/'
TARGET = os.path.join(HERE, 'data', 'app_v1')


def fetch(bucket_name, target=TARGET, client=None):
    """Download every object under PREFIX into a temporary folder, then swap it in. Returns the file count."""
    if client is None:
        from google.cloud import storage
        client = storage.Client()
    blobs = [b for b in client.list_blobs(bucket_name, prefix=PREFIX)
             if not b.name.endswith('/') and '/_staging/' not in b.name and not b.name.endswith('_SUCCESS')]
    if not any('/companies/' in b.name for b in blobs):
        raise RuntimeError('no extract found under gs://%s/%s' % (bucket_name, PREFIX))
    tmp = tempfile.mkdtemp(prefix='app_v1_', dir=os.path.dirname(target))
    try:
        for b in blobs:
            rel = b.name[len(PREFIX):]
            if '..' in rel.split('/'):
                continue
            dest = os.path.join(tmp, *rel.split('/'))
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            b.download_to_filename(dest)
        old = target + '_old'
        if os.path.isdir(target):
            os.replace(target, old)
        os.replace(tmp, target)
        shutil.rmtree(old, ignore_errors=True)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    return len(blobs)


def main():
    bucket = os.environ.get('SEC_DATA_BUCKET')
    if not bucket:
        print('fetch_data: SEC_DATA_BUCKET not set; using the extract baked into the image', flush=True)
        return 0
    try:
        n = fetch(bucket)
        print('fetch_data: downloaded %d files from gs://%s/%s' % (n, bucket, PREFIX), flush=True)
    except Exception as e:   # keep the baked-in copy; the app still starts
        print('fetch_data: could not refresh (%s: %s); using the extract baked into the image'
              % (type(e).__name__, str(e)[:200]), flush=True)
    return 0


if __name__ == '__main__':
    sys.exit(main())
