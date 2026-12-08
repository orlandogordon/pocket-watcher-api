"""add Reimbursement, Gambling and Cash Withdrawal subcategories

Revision ID: c2d4e6f8a0b1
Revises: a1f7c3d9e2b4
Create Date: 2026-12-08

Three subcategories added to the locked tree in src/constants/categories.py:
Income -> Reimbursement, Entertainment -> Gambling, Miscellaneous -> Cash
Withdrawal. Rows are hardcoded here (not read from the constants) so this
migration stays stable if the tree changes later. Idempotent: keyed on UUID.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'c2d4e6f8a0b1'
down_revision: Union[str, Sequence[str], None] = 'a1f7c3d9e2b4'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

# (parent uuid, sub name, sub uuid)
NEW_SUBCATEGORIES = [
    ("17ac387d-1817-48d5-85c6-84bd2af576e9", "Reimbursement", "00f708b7-737c-41e0-9fcd-3e45f7906cd7"),
    ("78bd0a07-5447-4cb6-b2d6-315d3d4cb4a0", "Gambling", "7ce74dfb-7206-49ec-bcf0-f89c930086d9"),
    ("0284c65f-1af6-48d2-9133-3d3ac3393ede", "Cash Withdrawal", "4d1e1651-ee5c-4776-b2ba-d016f122483d"),
]

_categories = sa.table(
    "categories",
    sa.column("db_id", sa.Integer),
    sa.column("uuid", sa.Uuid),
    sa.column("name", sa.String),
    sa.column("parent_category_id", sa.Integer),
)


def upgrade() -> None:
    from uuid import UUID

    bind = op.get_bind()
    for parent_uuid, name, sub_uuid in NEW_SUBCATEGORIES:
        parent_id = bind.execute(
            sa.select(_categories.c.db_id).where(_categories.c.uuid == UUID(parent_uuid))
        ).scalar_one()
        exists = bind.execute(
            sa.select(_categories.c.db_id).where(_categories.c.uuid == UUID(sub_uuid))
        ).first()
        if exists is None:
            bind.execute(_categories.insert().values(
                uuid=UUID(sub_uuid), name=name, parent_category_id=parent_id,
            ))
        else:
            bind.execute(_categories.update()
                .where(_categories.c.uuid == UUID(sub_uuid))
                .values(name=name, parent_category_id=parent_id))


def downgrade() -> None:
    from uuid import UUID

    bind = op.get_bind()
    for _parent_uuid, _name, sub_uuid in NEW_SUBCATEGORIES:
        bind.execute(_categories.delete().where(_categories.c.uuid == UUID(sub_uuid)))
