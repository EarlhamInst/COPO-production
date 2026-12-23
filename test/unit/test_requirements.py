'''Checks that every package listed in `requirements/base.txt` and
`requirements/dev.txt` is used directly in the project so that 
unused packages and dependencies of other packages don't build 
up in those files.

A package counts as used if one of these is true:
- its module is imported and the imported name is referenced
- its module is loaded by name e.g. `files('codespell_lib')`
- its module is named in the Django settings e.g. INSTALLED_APPS, MIDDLEWARE
- it is listed in `USED_WITHOUT_IMPORT` below, for packages such as command
  line tools that are never imported

To execute these tests, run: $ pytest test/unit/test_requirements.py
'''

import ast
import functools
import re
import warnings
from collections import Counter
from importlib.metadata import distribution, packages_distributions
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SETTINGS_DIR = ROOT / 'src' / 'main_config' / 'settings'

# Code that runs in the deployed app, and code that is only run by developers
APP_CODE = ('manage.py', 'common', 'src', 'shared_tools')
DEV_CODE = ('cli', 'test')

# Functions that take the name of the module to load
LOADERS = {'__import__', 'files', 'find_spec', 'import_module', 'import_string'}

# package: (file that shows it is used, text to find in that file)
USED_WITHOUT_IMPORT = {
    'black': ('pyproject.toml', '[tool.black]'),
    'gevent': ('src/celery.conf', '-P gevent'),
    # redis-py parses responses with hiredis if it is installed
    'hiredis': ('src/apps/copo_core/tasks.py', 'import redis'),
    'isort': ('pyproject.toml', '[tool.isort]'),
    # The C implementation that psycopg loads
    'psycopg-binary': ('src/main_config/settings/data.py', 'postgresql_psycopg2'),
    # Shell used by the 'Python: Django Shell' launch configuration
    'ptpython': ('.vscode/launch.json', '--ptpython'),
    # Provides the `base_url` fixture that pytest-playwright's fixtures use. Its
    # own fallback raises a `PytestRemovedIn10Warning`
    'pytest-base-url': ('test/playwright/conftest.py', 'browser_context_args'),
    # Provides the `page` and `browser` fixtures
    'pytest-playwright': ('test/playwright/conftest.py', 'browser_context_args'),
    'supervisor': ('deployment/web/Dockerfile', 'supervisord -c src/celery.conf'),
    # Time zone data for `TIME_ZONE` if the operating system has none
    'tzdata': ('src/main_config/settings/base.py', 'TIME_ZONE ='),
    # pandas engine for writing manifests
    'xlsxwriter': ('common/schemas/schema_handlers/base.py', "engine='xlsxwriter'"),
}


def _normalise(name):
    return re.sub(r'[-_.]+', '-', name).lower()


def _listed_packages(file_name):
    lines = (ROOT / 'requirements' / file_name).read_text().splitlines()
    return [
        _normalise(re.match(r'[\w.-]+', line).group())
        for line in map(str.strip, lines)
        if line and not line.startswith(('#', '-'))
    ]


BASE = _listed_packages('base.txt')
DEV = _listed_packages('dev.txt')


def _is_string(node):
    return isinstance(node, ast.Constant) and isinstance(node.value, str)


def _loaded_by_name(tree):
    # e.g. import_module('package.module') or importlib.resources.files('package')
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and node.args and _is_string(node.args[0]):
            function = getattr(node.func, 'attr', getattr(node.func, 'id', None))
            if function in LOADERS:
                yield node.args[0].value


def _used_imports(tree):
    # Imports that are never referenced are left out
    referenced = {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if (alias.asname or alias.name.split('.')[0]) in referenced:
                    yield alias.name
        elif isinstance(node, ast.ImportFrom) and not node.level:
            if any((a.asname or a.name) in referenced | {'*'} for a in node.names):
                yield node.module


@functools.cache
def _used_modules(paths):
    modules = set()
    for path in paths:
        path = ROOT / path
        for file in [path] if path.is_file() else path.rglob('*.py'):
            with warnings.catch_warnings():
                warnings.simplefilter('ignore', SyntaxWarning)
                tree = ast.parse(file.read_text(encoding='utf-8'))
            names = [*_used_imports(tree), *_loaded_by_name(tree)]
            modules.update(name.split('.')[0] for name in names)
            if SETTINGS_DIR in file.parents:
                modules.update(
                    node.value.split('.')[0]
                    for node in ast.walk(tree)
                    if _is_string(node)
                )
    return modules


@functools.cache
def _modules_by_package():
    modules = {}
    for module, packages in packages_distributions().items():
        for package in packages:
            modules.setdefault(_normalise(package), set()).add(module)
    return modules


def _is_used(package, paths):
    if package in USED_WITHOUT_IMPORT:
        file, text = USED_WITHOUT_IMPORT[package]
        return text in (ROOT / file).read_text(encoding='utf-8')

    distribution(package)  # Raises PackageNotFoundError if it is not installed
    return bool(_modules_by_package().get(package, set()) & _used_modules(paths))


@pytest.mark.parametrize('package', BASE)
def test_base_package_is_used_by_the_app(package):
    assert _is_used(package, APP_CODE), (
        f'{package} is listed in base.txt but the app does not use it. Remove it, or '
        'move it to dev.txt if only tests or developers use it. If it is used without '
        'being imported, add it to USED_WITHOUT_IMPORT.'
    )


@pytest.mark.parametrize('package', DEV)
def test_dev_package_is_used(package):
    assert _is_used(package, APP_CODE + DEV_CODE), (
        f'{package} is listed in dev.txt but is not used. Remove it, or add it to '
        'USED_WITHOUT_IMPORT if it is used without being imported.'
    )


def test_packages_are_listed_once():
    assert [name for name, count in Counter(BASE + DEV).items() if count > 1] == []


def test_packages_used_without_import_are_listed():
    assert set(USED_WITHOUT_IMPORT) - set(BASE + DEV) == set()
