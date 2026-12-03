# Copy to config.local.sh and fill in. config.local.sh is listed in .gitignore: it never gets committed.
DB_HOST=            # private IP of the database server, e.g. 10.0.1.23
SSH_USER=admin      # user on the database server
REDIS_PASSWORD=     # the REDIS_PASSWORD you put in db.env on the database server
ENDEE_ROOT_TOKEN=   # the root token ndd is started with

# only for tests 2 (speed vs recall), 5 (RAM and disk at 10M), 6 (machine size): they restore the 10M collections from S3
# and, in 2 and 6, change the instance type of the database server
DB_INSTANCE_ID=
CLIENT_INSTANCE_ID=
S3_BUCKET=
AWS_REGION=us-east-1
AWS_AZ=us-east-1a
