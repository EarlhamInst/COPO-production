#FROM python:3.10.13-bullseye
FROM python:3.12.16-slim-bookworm

ENV PYTHONUNBUFFERED=1

RUN apt-get update && apt-get upgrade -y && apt-get install -y \
    default-jre \
    rsync \
    #git \
    #nano \
    vim \
    less \
    libxml2-dev \
    python3 \
    build-essential \
    make \
    gcc \
    locales \
    python3-dev \
    python3-venv \
    python3-pip \
    ruby-dev \
    rubygems \
    poppler-utils \
    wget \
    curl \
    python-is-python3 && \
    gem install sass && \
    # Pin `pip` so that the build cache is invalidated when a newer pip is wanted.
    # An unpinned `pip install --upgrade pip` is reused from the cache and never
    # upgrades. Increase this version when Docker Scout flags pip's vendored packages.
    pip install --upgrade "pip==26.2.2" && \
    apt-get autoremove -y && apt-get clean -y && rm -rf /var/lib/apt/lists/*

# Create virtual environment
# Pin `pip` so that the build cache is invalidated when a newer pip is wanted.
# An unpinned `pip install --upgrade pip` is reused from the cache and never
# upgrades. Increase this version when Docker Scout flags pip's vendored packages.
RUN python -m venv /opt/venv && /opt/venv/bin/pip install --upgrade pip "pip==26.2.2"
ENV PATH="/opt/venv/bin:$PATH"

COPY ./requirements/ /tmp/requirements/
RUN pip install --use-deprecated=legacy-resolver -r /tmp/requirements/dev.txt

# Cached Docker image layers may contain stale Debian packages and miss security fixes.
# `OS_PATCH_ID` invalidates this layer on each release by applying 
# fresh upgrades without rebuilding the layers above.
ARG OS_PATCH_ID
RUN echo "Applying OS security updates ${OS_PATCH_ID}" && \
    apt-get update && apt-get upgrade -y && \
    apt-get clean -y && rm -rf /var/lib/apt/lists/*

RUN mkdir /copo
RUN mkdir /code

WORKDIR /copo
COPY . /code/

RUN mkdir -p /copo/tools/reposit/ena_cli && \
    wget -O /copo/tools/reposit/ena_cli/webin-cli.jar https://github.com/enasequence/webin-cli/releases/download/11.0.0/webin-cli-11.0.0.jar

# Add Aspera client to the path.
# It relates to `ASPERA_PATH` environment variable in the Docker compose files.
COPY ./shared_tools/reposit/.aspera/ /root/.aspera/
ENV PATH="/root/.aspera/cli/bin:$PATH"

# Note that since venv is installed at /opt/venv then, daphne is installed at /opt/venv/bin/daphne not /usr/local/bin/daphne
#
# CMD, not ENTRYPOINT: an exec-form ENTRYPOINT always runs, with any `command:`/
# CLI override merely appended as unused positional args to this "bash -c" --
# so `command: sleep infinity` (project_setup/compose.yaml) and one-off
# `docker run local_copo:v8.0.1 <cmd>` runs (e.g. the unit test suite) were
# silently ignored: this full production boot sequence ran regardless,
# including an rsync that overwrites the bind-mounted repo. As CMD, any
# override genuinely replaces this, the way both of those callers expect.
CMD ["bash","-c","rsync -avhW --no-compress --progress /code/ /copo/ &&  rm -rf /code/ && python manage.py migrate && python manage.py social_accounts && python manage.py setup_groups && python manage.py setup_form_schemas && python manage.py createcachetable && python manage.py collectstatic --noinput && supervisord -c src/celery.conf && supervisorctl -c src/celery.conf start all && /opt/venv/bin/daphne -b 0.0.0.0 -p 8000 src.main_config.asgi:application"]

#wget -nv -O- https://download.calibre-ebook.com/linux-installer.sh | sh /dev/stdin &&
