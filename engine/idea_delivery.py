"""Durable per-Creator idea batches and Telegram delivery state."""
from __future__ import annotations
import fcntl, hashlib, json, os, re, uuid
from datetime import datetime, timezone
from pathlib import Path

def _key(creator_id):
    value=str(creator_id or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}",value): raise ValueError("Invalid Creator ID.")
    return hashlib.sha256(value.encode()).hexdigest()[:16]
def _path(inbox,creator_id,batch_id):
    if not re.fullmatch(r"[a-f0-9]{16}",str(batch_id or "")): raise ValueError("Invalid batch ID.")
    return Path(inbox)/"idea_batches"/_key(creator_id)/(batch_id+".json")
def save_batch(inbox,creator_id,batch):
    if not isinstance(batch,dict) or batch.get("creator_id")!=creator_id: raise ValueError("Batch ownership mismatch.")
    path=_path(inbox,creator_id,batch.get("batch_id")); path.parent.mkdir(parents=True,exist_ok=True)
    with path.with_suffix(".lock").open("a+") as lock:
        fcntl.flock(lock.fileno(),fcntl.LOCK_EX)
        try:
            tmp=path.with_suffix(".tmp")
            tmp.write_text(json.dumps(batch,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
            os.replace(tmp,path)
        finally: fcntl.flock(lock.fileno(),fcntl.LOCK_UN)
    return path
def create_batch(inbox,creator_id,topics):
    if not isinstance(topics,list) or not 2<=len(topics)<=4: raise ValueError("Batch must contain 2–4 ideas.")
    ideas=[]
    for item in topics:
        if not isinstance(item,dict): raise ValueError("Malformed idea.")
        title=" ".join(str(item.get("title") or "").split())
        niche=" ".join(str(item.get("niche") or item.get("area") or "").split())
        premise=" ".join(str(item.get("premise") or "").split())
        if not title or not niche or not 45<=len(premise.split())<=75: raise ValueError("Idea failed final output validation.")
        ideas.append({**item,"idea_id":uuid.uuid4().hex[:12],"delivery_status":"pending"})
    batch={"schema_version":1,"batch_id":uuid.uuid4().hex[:16],"creator_id":creator_id,
           "status":"pending_delivery","created_at":datetime.now(timezone.utc).isoformat(),"ideas":ideas}
    save_batch(inbox,creator_id,batch); return batch
def load_batch(inbox,creator_id,batch_id):
    data=json.loads(_path(inbox,creator_id,batch_id).read_text(encoding="utf-8"))
    if not isinstance(data,dict) or data.get("creator_id")!=creator_id or data.get("batch_id")!=batch_id or not isinstance(data.get("ideas"),list):
        raise ValueError("Batch ownership or structure invalid.")
    return data
def pending_batches(inbox,creator_id):
    root=Path(inbox)/"idea_batches"/_key(creator_id)
    if not root.is_dir(): return []
    found=[]
    for path in root.glob("*.json"):
        try:
            item=json.loads(path.read_text(encoding="utf-8"))
            if isinstance(item,dict) and item.get("creator_id")==creator_id and item.get("status")=="pending_delivery" and any(isinstance(x,dict) and x.get("delivery_status")=="pending" for x in item.get("ideas",[])): found.append(item)
        except (OSError,ValueError): continue
    return sorted(found,key=lambda x:str(x.get("created_at","")))
def mark_delivered(inbox,creator_id,batch,idea_id):
    found=False
    for item in batch.get("ideas",[]):
        if isinstance(item,dict) and item.get("idea_id")==idea_id:
            item["delivery_status"]="delivered"; item["delivered_at"]=datetime.now(timezone.utc).isoformat(); found=True; break
    if not found: raise ValueError("Idea is not part of batch.")
    batch["status"]="pending_delivery" if any(x.get("delivery_status")=="pending" for x in batch["ideas"] if isinstance(x,dict)) else "delivered"
    save_batch(inbox,creator_id,batch); return batch
def get_idea(batch,idea_id):
    return next((x for x in batch.get("ideas",[]) if isinstance(x,dict) and x.get("idea_id")==idea_id),None)
