"""Base player table shared by lifecycle migrations and legacy storage."""


def ensure_user_xiuxian_table(connection) -> None:
    connection.execute('''CREATE TABLE IF NOT EXISTS "user_xiuxian" (
      "id" INTEGER PRIMARY KEY,
      "user_id" TEXT NOT NULL,
      "sect_id" INTEGER DEFAULT NULL,
      "sect_position" INTEGER DEFAULT NULL,
      "stone" integer DEFAULT 0,
      "root" TEXT,
      "root_type" TEXT,
      "root_level" integer DEFAULT 0,
      "level" TEXT,
      "power" integer DEFAULT 0,
      "create_time" integer,
      "is_sign" integer DEFAULT 0,
      "is_beg" integer DEFAULT 0,
      "is_novice" integer DEFAULT 0,
      "is_ban" integer DEFAULT 0,
      "exp" integer DEFAULT 0,
      "work_num" integer DEFAULT 5,
      "user_name" TEXT DEFAULT NULL,
      "level_up_cd" integer DEFAULT NULL,
      "level_up_rate" integer DEFAULT 0,
      "mixelixir_num" integer DEFAULT 0,
      "puppet_status" integer DEFAULT 0
    )''')
