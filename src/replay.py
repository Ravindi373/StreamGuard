import argparse
import uuid
from pathlib import Path
import pyarrow.parquet as pq
from src.common import Event, setup, producer, send, TOPIC, now

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--path",default="/archive")
    parser.add_argument("--new-ids",action="store_true")
    args=parser.parse_args()
    setup()
    p=producer()
    for file in sorted(Path(args.path).glob("*.parquet")):
        for row in pq.read_table(file).to_pylist():
            data={k:row[k] for k in Event.model_fields}
            if args.new_ids:
                data.update(id=str(uuid.uuid4()),ts=now())
            e=Event.model_validate(data)
            send(p,TOPIC,e.model_dump_json(),f"{e.source}:{e.metric}")
if __name__=="__main__":
    main()
