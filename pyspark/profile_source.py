"""Pandas profiling companion; preserves original source and reports only aggregates."""
import argparse,csv,json
from pathlib import Path
import pandas as pd

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("raw_dir",type=Path)
    parser.add_argument("output",type=Path)
    args=parser.parse_args()
    records=[]
    for p in sorted(args.raw_dir.iterdir()):
        if p.suffix==".csv":
            frame=pd.read_csv(p,dtype=str,keep_default_na=False)
            inferred=pd.read_csv(p,low_memory=False).dtypes.astype(str).to_dict()
        elif p.suffix==".jsonl":
            frame=pd.json_normalize([json.loads(line) for line in p.open(encoding="utf-8")])
            inferred=frame.dtypes.astype(str).to_dict()
        else:continue
        missing={c:int((frame[c].isna() | frame[c].astype(str).str.strip().eq("")).sum()) for c in frame}
        records.append(dict(file=p.name,bytes=p.stat().st_size,rows=len(frame),columns=json.dumps(list(frame)),
            inferred_types=json.dumps(inferred),null_counts=json.dumps(missing),null_rates=json.dumps({k:round(v/len(frame),8) if len(frame) else 0 for k,v in missing.items()}),
            repeated_key_rows=int(frame.duplicated(subset=[frame.columns[0]]).sum()),exact_duplicate_rows=int(frame.duplicated().sum())))
    args.output.parent.mkdir(parents=True,exist_ok=True)
    pd.DataFrame(records).to_csv(args.output,index=False)
if __name__=="__main__":main()
