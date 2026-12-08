# Docker Deployment

This guide shows you how to deploy the FIRST Inference Gateway using Docker and Docker Compose.

## Prerequisites

- Docker Desktop 4.29+ (or Docker Engine 24+) with Docker Compose v2
- Git
- Globus Account and registered applications
- At least 4GB RAM available for containers

## Step 1: Clone the Repository

```bash
git clone https://github.com/argonne-lcf/FIRST.git
cd inference-gateway
```

## Step 2: Configure Environment

Create a `.env` file from the [example environment file](https://github.com/argonne-lcf/FIRST/blob/main/env.example) and customize the `.env` file following the instructions found in the example file:
```bash
cp env.example .env
```

Make sure you include all of the Globus UUIDs and secrets generated during the [Globus setup](globus-setup.md) stage. You can generate the `SECRET_KEY` variable with the following Django command (if installed):
```bash
python -c 'from django.core.management.utils import get_random_secret_key; print(get_random_secret_key())'
```

!!! warning "Production Security"
    For production deployments:
    
    - Set `RUNNING_AUTOMATED_TEST_SUITE=False`
    - Set `DEBUG=False`
    - Use secure passwords and secrets
    - Add your domain to `ALLOWED_HOSTS` or use "*" if appropriate
    - Add at least one Globus High Assurance policy (`GLOBUS_POLICIES`)
    - Set authorized IDP domains (`AUTHORIZED_IDP_DOMAINS`) to match the policy
    - Consider using secrets management (e.g., Docker secrets)

## Step 3: Start the Services
```bash
cd deploy/docker
docker-compose up -d --build
```

The `docker-compose.yml` includes:

### Core Services

- **inference-gateway**: Django API application (internal port 8000)
- **postgres**: PostgreSQL 18 database (internal port 5432)
- **redis**: Redis 7 cache (internal port 6379)
- **nginx**: Reverse proxy (internal port 80 exposed to localhost port 8000)

### Optional Services

You can add these to your compose file:

- **prometheus**: Metrics collection
- **grafana**: Visualization dashboard

Verify that the core-service containers are running:
```bash
docker-compose ps
```

## Step 4: Initialize the Database

Run migrations:

```bash
docker-compose exec inference-gateway python manage.py makemigrations
docker-compose exec inference-gateway python manage.py migrate
```

## Step 5: Test the Gateway

Check that the gateway is running:
```bash
curl http://localhost:8000/resource_server/whoami
```

If everything is running, the command should give you the following error:
```bash
Missing ('Authorization': 'Bearer <your-access-token>') in request headers.
```

## Common Commands

### View logs

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f inference-gateway
```

### Restart services

```bash
# All services
docker-compose restart

# Specific service
docker-compose restart inference-gateway
```

### Stop services

```bash
docker-compose down
```

### Stop and remove volumes (clean slate)

```bash
docker-compose down -v
```

### Access container shell

```bash
docker-compose exec inference-gateway /bin/bash
```

### Run Django management commands

```bash
docker-compose exec inference-gateway python manage.py <command>
```

## Upgrading from PostgreSQL 15

PostgreSQL major upgrades require a logical data migration. PostgreSQL 18 cannot directly use a PostgreSQL 15 `PGDATA` directory. The Compose file therefore uses the PostgreSQL 18 image layout: the volume is mounted at `/var/lib/postgresql`, and the new cluster lives in `/var/lib/postgresql/18/docker`.

!!! warning "Back up before upgrading"
    Do not run `docker-compose down -v` or delete the existing `postgres_data` volume. Keep it and the logical backup until the restored database has been verified.

1. While the PostgreSQL 15 container is still running, create and validate a custom-format backup:

    ```bash
    cd deploy/docker
    docker-compose exec -T postgres sh -c \
      'pg_dump --format=custom --username="$POSTGRES_USER" --dbname="$POSTGRES_DB"' \
      > postgres-15-backup.dump
    docker-compose exec -T postgres pg_restore --list \
      < postgres-15-backup.dump > /dev/null
    ```

2. Stop the old services without deleting volumes:

    ```bash
    docker-compose down
    ```

3. Start PostgreSQL 18. Check its logs and wait for initialization to finish:

    ```bash
    docker-compose up -d postgres
    docker-compose logs postgres
    ```

4. Restore the application database into the new cluster:

    ```bash
    docker-compose exec -T postgres sh -c \
      'pg_restore --clean --if-exists --no-owner --username="$POSTGRES_USER" --dbname="$POSTGRES_DB"' \
      < postgres-15-backup.dump
    ```

5. Start the remaining services, apply any newer migrations, and verify the application:

    ```bash
    docker-compose up -d --build
    docker-compose exec inference-gateway python manage.py migrate
    ```

The `pg_dump` backup covers one application database, not cluster-wide roles or settings. Deployments with additional databases or custom roles also need a `pg_dumpall`-based migration. See the [PostgreSQL upgrade documentation](https://www.postgresql.org/docs/18/upgrading.html) and the [official image's `PGDATA` notes](https://hub.docker.com/_/postgres) before migrating a production deployment.

## Updating the Deployment

Pull latest changes:

```bash
git pull origin main
docker-compose build
docker-compose up -d
docker-compose exec inference-gateway python manage.py migrate
```

## Troubleshooting

### Gateway won't start

Check logs:

```bash
docker-compose logs inference-gateway
```

Common issues:

- Missing environment variables
- Database connection failed
- Port 8000 already in use

### Database connection errors

Verify PostgreSQL is running:

```bash
docker-compose ps postgres
```

Check database logs:

```bash
docker-compose logs postgres
```

### 502 Bad Gateway from Nginx

Vefiry that the gateway container is running:

```bash
docker-compose ps inference-gateway
```

Verify nginx configuration:

```bash
docker-compose exec nginx nginx -t
```

## Next Steps

- [Configure Inference Backends](../inference-setup/index.md)
- [Production Best Practices](../deployment/production.md)
- [Monitoring Setup](../monitoring.md)

## Additional Resources

- [Docker Compose Documentation](https://docs.docker.com/compose/)
- [Configuration Reference](configuration.md)
- [User Guide](../../user-guide/index.md)
