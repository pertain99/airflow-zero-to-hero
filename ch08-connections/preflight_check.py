"""Chapter 8: Pre-flight connection check pattern."""
from airflow.decorators import task

@task
def preflight_check():
    """Verify all connections and variables before pipeline runs."""
    from airflow.hooks.base import BaseHook
    from airflow.models import Variable

    errors = []

    required_connections = {
        "shopmess_warehouse": "postgres",
        "shopmess_s3": "aws",
        "shopmess_slack": "http",
    }

    for conn_id, expected_type in required_connections.items():
        try:
            conn = BaseHook.get_connection(conn_id)
            if conn.conn_type != expected_type:
                errors.append(f"⚠️ Connection '{conn_id}' has type '{conn.conn_type}', expected '{expected_type}'")
            else:
                print(f"✅ Connection '{conn_id}' exists (type: {conn.conn_type})")
        except Exception as e:
            errors.append(f"❌ Missing connection: {conn_id} — {e}")

    required_vars = ["shopmess_config"]
    for var_name in required_vars:
        try:
            val = Variable.get(var_name)
            print(f"✅ Variable '{var_name}' exists ({len(val)} chars)")
        except KeyError:
            errors.append(f"❌ Missing variable: {var_name}")

    if errors:
        raise RuntimeError(f"Pre-flight check failed:\n" + "\n".join(errors))

    print("🚀 All pre-flight checks passed!")
