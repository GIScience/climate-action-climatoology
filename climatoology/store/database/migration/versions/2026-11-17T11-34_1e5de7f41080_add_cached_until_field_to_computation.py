"""add cached_until field to computation

Revision ID: 1e5de7f41080
Revises: 571c83b3f675
Create Date: 2026-11-17 11:34:02.211953

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = '1e5de7f41080'
down_revision: Union[str, None] = '571c83b3f675'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.add_column('computation', sa.Column('cached_until', sa.DateTime(), nullable=True), schema='ca_base')
    op.execute(sa.text('update ca_base.computation set cached_until = valid_until;'))
    op.alter_column('computation', 'cached_until', nullable=False, schema='ca_base')
    op.execute(
        sa.text("""update
	ca_base.computation
set
	valid_until = cl.request_ts + t.computation_shelf_life
from
	ca_base.computation c
join ca_base.computation_lookup cl on
	c.correlation_uuid = cl.user_correlation_uuid::text
join ca_base.plugin_info t on
	c.plugin_key = t."key"
where
	c.cache_epoch >0;
""")
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.execute(sa.text('update ca_base.computation set valid_until = cached_until;'))
    op.drop_column('computation', 'cached_until', schema='ca_base')
