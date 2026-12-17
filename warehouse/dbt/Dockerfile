FROM ghcr.io/dbt-labs/dbt-postgres:1.8.2

WORKDIR /usr/app/dbt
COPY warehouse/dbt /usr/app/dbt

ENV DBT_PROFILES_DIR=/usr/app/dbt

ENTRYPOINT ["dbt"]
CMD ["build"]
