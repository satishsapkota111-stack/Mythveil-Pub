"""Offline tests for durable idea delivery and stable callback batches."""
import tempfile, unittest
from idea_delivery import create_batch,load_batch,pending_batches,mark_delivered,get_idea
assert create_batch.__module__ == "engine.idea_delivery", "Creator compatibility module must delegate to the canonical engine implementation."
class IdeaDeliveryContracts(unittest.TestCase):
 def idea(self,title="A concrete story hook"):
  return {"title":title,"niche":"Everyday technology","premise":"People often trust the battery percentage on their phones, but that number hides several different processes. This story explains what the estimate actually means, why it changes suddenly, and what users can do when the reading seems wrong. The goal is to replace guesswork with a clearer explanation viewers can immediately use.","url":"mythveil-idea://sample"}
 def test_batch_persists_with_stable_ids(self):
  with tempfile.TemporaryDirectory() as d:
   b=create_batch(d,"creator_2",[self.idea(),self.idea("A second distinct hook")])
   x=load_batch(d,"creator_2",b["batch_id"])
   self.assertEqual(x["status"],"pending_delivery"); self.assertTrue(get_idea(x,x["ideas"][0]["idea_id"]))
 def test_partial_delivery_retries_only_pending(self):
  with tempfile.TemporaryDirectory() as d:
   b=create_batch(d,"creator_2",[self.idea(),self.idea("A second distinct hook")])
   first=b["ideas"][0]["idea_id"]; mark_delivered(d,"creator_2",b,first)
   p=pending_batches(d,"creator_2"); self.assertEqual(len(p),1)
   self.assertEqual([x["idea_id"] for x in p[0]["ideas"] if x["delivery_status"]=="pending"],[b["ideas"][1]["idea_id"]])
   self.assertEqual(load_batch(d,"creator_2",b["batch_id"])["ideas"][0]["delivery_status"],"delivered")
 def test_creator_isolation(self):
  with tempfile.TemporaryDirectory() as d:
   b=create_batch(d,"creator_2",[self.idea(),self.idea("A second distinct hook")])
   with self.assertRaises((FileNotFoundError,ValueError)): load_batch(d,"mythveil_creator",b["batch_id"])
 def test_bad_output_rejected(self):
  with tempfile.TemporaryDirectory() as d:
   x=self.idea(); x["premise"]="Too short."
   with self.assertRaises(ValueError): create_batch(d,"creator_2",[x,self.idea("A second distinct hook")])

 def test_creator_rejection_callback_imports_batch_lookup(self):
  from pathlib import Path
  import ast
  source = Path(__file__).resolve().parents[1] / "creator" / "bot.py"
  tree = ast.parse(source.read_text(encoding="utf-8"))
  imported = {
   alias.name
   for node in tree.body
   if isinstance(node, ast.ImportFrom) and node.module == "idea_delivery"
   for alias in node.names
  }
  self.assertIn("get_idea", imported, "review_topic uses get_idea for stable batch callbacks; Creator must import it.")

if __name__ == "__main__":
 unittest.main()
