"""Evalúa el cierre automático por fecha civil chilena, no UTC.

No ejecuta la función ni cambia filas existentes, incluso las ya cerradas.
Revision ID: 20270101_0001_cierre_cl
Revises: 20261027_0003_cursos_ti_educacion_ambiente
"""
from alembic import op

revision = "20270101_0001_cierre_cl"
down_revision = "20261027_0003_cursos_ti_educacion_ambiente"
branch_labels = None
depends_on = None


def _replace_function(today_sql: str) -> None:
    op.execute(f"""
    CREATE OR REPLACE FUNCTION cerrar_ofertas_vencidas()
    RETURNS INTEGER AS $$
    DECLARE
        v_count INTEGER;
    BEGIN
        UPDATE ofertas
        SET activa = FALSE,
            actualizada_en = NOW(),
            fecha_cierre_detectada = NOW()
        WHERE activa = TRUE
          AND fecha_cierre IS NOT NULL
          AND fecha_cierre < {today_sql};
        GET DIAGNOSTICS v_count = ROW_COUNT;
        RETURN v_count;
    END;
    $$ LANGUAGE plpgsql;
    """)


def upgrade() -> None:
    _replace_function("(NOW() AT TIME ZONE 'America/Santiago')::date")


def downgrade() -> None:
    _replace_function("CURRENT_DATE")
