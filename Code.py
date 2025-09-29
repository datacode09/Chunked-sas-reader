from smb.SMBConnection import SMBConnection
import pyreadstat
import pandas as pd
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import os

def download_sas_from_smb(server_name, server_ip, share_name, remote_path, local_path, user, password, domain='', port=139):
    """Download a SAS file from SMB share using pysmb."""
    conn = SMBConnection(user, password, "python-client", server_name, domain=domain, use_ntlm_v2=True)
    assert conn.connect(server_ip, port)
    with open(local_path, 'wb') as f:
        conn.getFile(share_name, remote_path, f)
    conn.close()

def chunked_sas_reader(sas_file_path, chunk_size):
    reader = pyreadstat.read_file_in_chunks(
        pyreadstat.read_sas7bdat, sas_file_path, chunksize=chunk_size)
    for df, _meta in reader:
        yield df

def write_parquet_chunks(sas_file_path, output_dir, chunk_size):
    os.makedirs(output_dir, exist_ok=True)
    for i, df in enumerate(chunked_sas_reader(sas_file_path, chunk_size)):
        out_path = os.path.join(output_dir, f"part_{i:05d}.parquet")
        df.to_parquet(out_path, index=False)
        print(f"Wrote {out_path} ({len(df)} rows)")

def merge_parquet_chunks(input_dir, output_file, compression="snappy"):
    dataset = ds.dataset(input_dir, format="parquet")
    pq.write_table(dataset.to_table(), output_file, compression=compression)
    print(f"Merged parquet saved at {output_file}")

def sas_from_smb_to_parquet(server_name, server_ip, share_name, remote_path, user, password, local_file, chunk_dir, output_file, chunk_size=500_000, domain="", port=139):
    download_sas_from_smb(server_name, server_ip, share_name, remote_path, local_file, user, password, domain, port)
    write_parquet_chunks(local_file, chunk_dir, chunk_size)
    merge_parquet_chunks(chunk_dir, output_file)

# Example usage:
if __name__ == "__main__":
    server_name = "YOUR_SERVER"
    server_ip = "192.168.1.100"
    share_name = "SHARE"
    remote_path = "large.sas7bdat"
    user = "USERNAME"
    password = "PASSWORD"
    local_file = "large_temp.sas7bdat"
    chunk_dir = "parquet_chunks"
    output_file = "output.parquet"
    chunk_size = 500_000

    sas_from_smb_to_parquet(
        server_name, server_ip, share_name, remote_path,
        user, password, local_file, chunk_dir, output_file, chunk_size
    )
