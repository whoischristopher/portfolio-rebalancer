"""
db_guard.py – Refuse to start in production on a database file that doesn't exist yet.

SQLite creates a missing file on first connect, and db.create_all() then fills it with
empty tables. If the data volume isn't mounted where the app expects (a different compose
folder, a Portainer stack resolving ./data against its own stack folder, a deleted data
directory), the app would start on a brand-new database, and the next sign-in would show
"Your account has been created" while the real data sits untouched somewhere else.

So in production a missing database file is an error unless the operator explicitly asks
for a new one with ALLOW_NEW_DATABASE=1 (first install only: remove it afterwards).
"""
import os

TRUTHY = {'1', 'true', 'yes', 'on'}


def sqlite_file_path(url):
    """Filesystem path of a file-based SQLite URL, or None (other engines, in-memory)."""
    if url is None or not url.drivername.startswith('sqlite'):
        return None
    database = url.database
    if not database or database == ':memory:' or database.startswith('file:'):
        return None
    return os.path.abspath(database)


def missing_database_error(db_path, production, allow_new):
    """Error message if the app must not start, else None."""
    if not production or allow_new or db_path is None or os.path.exists(db_path):
        return None
    folder = os.path.dirname(db_path)
    try:
        contents = sorted(os.listdir(folder)) if os.path.isdir(folder) else None
    except OSError:
        contents = None
    if contents is None:
        found = f'{folder} does not exist.'
    elif contents:
        found = f'{folder} contains: {", ".join(contents[:10])}{" …" if len(contents) > 10 else ""}.'
    else:
        found = f'{folder} is empty.'
    return (
        f'Refusing to start: no database at {db_path}. {found}\n'
        'If you expected your existing data, the data volume is probably not mounted where you think. '
        'Check the container\'s mounts with\n'
        '  docker inspect portfolio_rebalancer --format \'{{range .Mounts}}{{.Source}} -> {{.Destination}}{{"\\n"}}{{end}}\'\n'
        'Relative paths such as ./data resolve against the folder compose runs from – a Portainer stack '
        'resolves them against its own stack folder, so use absolute paths there.\n'
        'If this is a new install, start once with ALLOW_NEW_DATABASE=1 to create the database, then remove it.'
    )


def check_database_present(url):
    """Raise RuntimeError if production would start on a database file that doesn't exist."""
    error = missing_database_error(
        sqlite_file_path(url),
        production=os.getenv('FLASK_ENV') == 'production',
        allow_new=os.getenv('ALLOW_NEW_DATABASE', '').strip().lower() in TRUTHY,
    )
    if error:
        raise RuntimeError(error)
