import json
import tempfile
import unittest
from pathlib import Path
from nonebot_plugin_xiuxian_2.features.sect.application import SectApplication
from nonebot_plugin_xiuxian_2.features.sect.repository import SectRenameSqlRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger
from tests.test_db_backend import db_backend
class SectLeaveRepositoryTests(unittest.TestCase):
 def setUp(self):
  self.t=tempfile.TemporaryDirectory();self.db=Path(self.t.name)/'s.db'
  with db_backend.transaction(self.db) as c:
   c.execute('CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,sect_id INTEGER,sect_position INTEGER,sect_contribution INTEGER,user_name TEXT)');c.execute("INSERT INTO user_xiuxian VALUES('member',1,3,20,'成员')");c.execute("INSERT INTO user_xiuxian VALUES('owner',1,0,20,'宗主')");c.execute('CREATE TABLE sects(sect_id INTEGER PRIMARY KEY,sect_name TEXT)');c.execute("INSERT INTO sects VALUES(1,'宗门')");c.execute('CREATE TABLE sect_member_removal_operations(operation_id TEXT PRIMARY KEY,operation_type TEXT,actor_id TEXT,target_id TEXT,sect_id INTEGER,sect_name TEXT,actor_name TEXT,target_name TEXT,actor_position INTEGER,target_position INTEGER)')
  with DatabaseUnitOfWork(self.db) as uow:OperationLedger().ensure_schema(uow)
  self.r=SectRenameSqlRepository(self.db)
  self.app=SectApplication(self.db)
 def tearDown(self):self.t.cleanup()
 def test_success_duplicate(self):
  a=self.r.leave('x','member',owner_position=0);b=self.r.leave('x','member',owner_position=0);self.assertEqual(('left','duplicate'),(a['status'],b['status']))

 def test_owner_rejection_reason_and_subject_persist_and_replay(self):
  request=dict(operation_id='owner-leave',user_id='owner',owner_position=0)
  first=self.app.leave(**request)
  replay=self.app.leave(**request)
  owner_message='宗主无法直接退出宗门，如确有需要，请完成宗主传位后另行尝试。'
  self.assertEqual((first.status,first.code,first.data['reason'],first.data['subject'],first.message),('rejected','owner_cannot_leave','owner_cannot_leave','actor',owner_message))
  self.assertEqual((replay.status,replay.replayed,replay.code,replay.data),("rejected",True,first.code,first.data))
  with db_backend.connection(self.db) as c:
   row=c.execute("SELECT status,result_json FROM operation_ledger WHERE operation_id='owner-leave' AND action='sect.leave'").fetchone()
  self.assertEqual(row['status'],'rejected')
  receipt=json.loads(row['result_json'])
  self.assertEqual((receipt['code'],receipt['message'],receipt['data']['reason'],receipt['data']['subject']),
                   ('owner_cannot_leave',owner_message,'owner_cannot_leave','actor'))

 def test_other_leave_refusals_keep_specific_reason_and_subject(self):
  cases=(
   ('missing-user','absent','user_not_found','actor'),
   ('not-member','member','not_in_sect','actor'),
   ('missing-sect','member','sect_not_found','sect'),
  )
  with db_backend.transaction(self.db) as c:c.execute("UPDATE user_xiuxian SET sect_id=NULL WHERE user_id='member'")
  for operation_id,user_id,reason,subject in cases:
   with self.subTest(reason=reason):
    if reason=='sect_not_found':
     with db_backend.transaction(self.db) as c:c.execute("UPDATE user_xiuxian SET sect_id=99 WHERE user_id='member'")
    outcome=self.app.leave(operation_id=operation_id,user_id=user_id)
    self.assertEqual((outcome.code,outcome.data['reason'],outcome.data['subject']),(reason,reason,subject))
if __name__=='__main__':unittest.main()
