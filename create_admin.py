
import sys

from dotenv import load_dotenv
from app.database import SessionLocal
from app.models.user import User
from app.core.security import get_password_hash

# 加载 backend 目录下的 .env
load_dotenv()


def main():
    import os

    username = os.getenv("INITIAL_ADMIN_USERNAME")
    password = os.getenv("INITIAL_ADMIN_PASSWORD")

    if not username or not password:
        print("错误：请在 .env 中设置 INITIAL_ADMIN_USERNAME 和 INITIAL_ADMIN_PASSWORD")
        sys.exit(1)

    if not 9 <= len(password) <= 12:
        print("错误：超级管理员密码长度必须为 9～12 位")
        sys.exit(1)

    db = SessionLocal()

    try:
        existing = db.query(User).filter(
            User.username == username
        ).first()

        if existing:
            print("该用户名已经存在，不重复创建。")
            return

        admin = User(
            username=username,
            nickname="超级管理员",
            password_hash=get_password_hash(password),
            role="SUPER_ADMIN",
            status=1
        )

        db.add(admin)
        db.commit()

        print("超级管理员创建成功！")
        print("用户名：", username)
        print("角色：SUPER_ADMIN")

    except Exception as e:
        db.rollback()
        print("管理员创建失败：", str(e))
        sys.exit(1)

    finally:
        db.close()


if __name__ == "__main__":
    main()
