<?php

namespace DreamFactory\Core\MongoDb\Services;

use DreamFactory\Core\Components\RequireExtensions;
use DreamFactory\Core\Database\Services\BaseDbService;
use DreamFactory\Core\Exceptions\InternalServerErrorException;
use DreamFactory\Core\MongoDb\Database\Schema\Schema as DatabaseSchema;
use DreamFactory\Core\MongoDb\Resources\Table;
use DreamFactory\Core\Utility\ScriptingSetting;
use Illuminate\Database\DatabaseManager;
use MongoDB\Laravel\Connection;
use \Illuminate\Support\Arr;

/**
 * MongoDb
 *
 * A service to handle MongoDB NoSQL (schema-less) database
 * services accessed through the REST API.
 */
class MongoDb extends BaseDbService
{
    //*************************************************************************
    //	Traits
    //*************************************************************************

    use RequireExtensions;

    //*************************************************************************
    //	Constants
    //*************************************************************************

    /**
     * Connection string prefix
     */
    const DSN_PREFIX = 'mongodb://';

    //*************************************************************************
    //	Members
    //*************************************************************************

    /**
     * @var Connection
     */
    protected $dbConn = null;

    //*************************************************************************
    //	Methods
    //*************************************************************************

    /**
     * Create a new MongoDbSvc
     *
     * @param array $settings
     *
     * @throws \InvalidArgumentException
     * @throws \Exception
     */
    public function __construct($settings = [])
    {
        parent::__construct($settings);

        $this->config['driver'] = 'mongodb';
        if (!empty($dsn = strval(Arr::get($this->config, 'dsn')))) {
            // add prefix if not there
            if (!preg_match('/mongodb(\+srv)?\:\/\//', $dsn)) {
                $dsn = static::DSN_PREFIX . $dsn;
                $this->config['dsn'] = $dsn;
            }
        }

        // laravel database config requires options to be [], not null
        if (empty($options = Arr::get($this->config, 'options', []))) {
            $this->config['options'] = [];
        }
        if (empty($db = Arr::get($this->config, 'database'))) {
            if (!empty($db = Arr::get($this->config, 'options.db'))) {
                $this->config['database'] = $db;
            } elseif (!empty($db = Arr::get($this->config, 'options.database'))) {
                $this->config['database'] = $db;
            } else {
                //  Attempt to find db in connection string
                $db = strstr(preg_replace('/mongodb(\+srv)?\:\/\//', '', $dsn), '/');
                if (false !== $pos = strpos($db, '?')) {
                    $db = substr($db, 0, $pos);
                }
                $db = trim($db, '/');
                $this->config['database'] = $db;
            }
        }

        if (empty($db)) {
            throw new InternalServerErrorException("No MongoDb database selected in configuration.");
        }

        $driverOptions = (array)Arr::get($this->config, 'driver_options');
        static::checkDriverOptions($driverOptions);
        if (null !== $context = Arr::get($driverOptions, 'context')) {
            //  Automatically creates a stream from context
            $this->config['driver_options']['context'] = stream_context_create($context);
        }

        if (empty($prefix = Arr::get($this->config, 'dsn'))) {
            $host = Arr::get($this->config, 'host');
            $port = Arr::get($this->config, 'port');
            $username = Arr::get($this->config, 'username');
            $prefix = $host . $port . $username . $db;
        }
        $this->setConfigBasedCachePrefix($prefix . ':');
    }

    /**
     * While all scripting is disabled for this instance, refuses the driver option autoEncryption, with which the
     * MongoDB driver loads the crypt_shared library or starts mongocryptd as configured.
     *
     * @param mixed $driverOptions
     *
     * @throws \DreamFactory\Core\Exceptions\ServiceUnavailableException
     */
    public static function checkDriverOptions($driverOptions)
    {
        if (!is_array($driverOptions)) {
            return;
        }
        foreach (array_keys($driverOptions) as $key) {
            if (0 === strcasecmp((string)$key, 'autoEncryption')) {
                ScriptingSetting::check(
                    'The MongoDB driver option autoEncryption',
                    'Remove it from the driver options.'
                );
            }
        }
    }

    public function getResourceHandlers()
    {
        $handlers = parent::getResourceHandlers();

        $handlers[Table::RESOURCE_NAME] = [
            'name'       => Table::RESOURCE_NAME,
            'class_name' => Table::class,
            'label'      => 'Table',
        ];

        return $handlers;
    }

    protected function initializeConnection()
    {
        // add config to global for reuse, todo check existence and update?
        config(['database.connections.service.' . $this->name => $this->config]);
        /** @type DatabaseManager $db */
        $db = app('db');
        $this->dbConn = $db->connection('service.' . $this->name);
        $this->schema = new DatabaseSchema($this->dbConn);
    }

    /**
     * Object destructor
     */
    public function __destruct()
    {
        if (env('APP_ENV') !== 'testing') {
            /** @type DatabaseManager $db */
            $db = app('db');
            $db->disconnect('service.' . $this->name);
        }
        parent::__destruct();
    }
}