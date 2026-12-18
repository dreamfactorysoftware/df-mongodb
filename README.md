# df-mongodb
DreamFactory MongoDB Service

This is a service library for the DreamFactory platform containing a MongoDB database service and resources.


## Turning off all scripting

With `DF_SCRIPTING_DISABLE=all` (or `true`, `1`, `yes`, `on`), the driver option `autoEncryption`, with which the MongoDB
driver loads the crypt_shared library or starts mongocryptd as configured, is refused for MongoDB and GridFS services.
This is checked when the configuration is saved and when a MongoDB or GridFS service connects, and answers 503. With the
setting unset, or naming only some engines, these services work as before.

## Overview

DreamFactory is a secure, self-hosted enterprise data access platform that provides governed API access to any data source, connecting enterprise applications and on-prem LLMs with role-based access and identity passthrough.
