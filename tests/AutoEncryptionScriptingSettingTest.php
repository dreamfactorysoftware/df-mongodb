<?php

use DreamFactory\Core\Exceptions\ServiceUnavailableException;
use DreamFactory\Core\MongoDb\Components\GridFsSystem;
use DreamFactory\Core\MongoDb\Models\GridFsConfig;
use DreamFactory\Core\MongoDb\Models\MongoDbConfig;
use DreamFactory\Core\MongoDb\Services\MongoDb;
use Illuminate\Config\Repository;
use Illuminate\Container\Container;
use PHPUnit\Framework\TestCase;

/**
 * The MongoDB driver option autoEncryption while DF_SCRIPTING_DISABLE turns off all scripting.
 */
class AutoEncryptionScriptingSettingTest extends TestCase
{
    /** @var Container|null */
    protected $previous;

    protected function setUp(): void
    {
        parent::setUp();

        $this->previous = Container::getInstance();
        $app = new Container();
        Container::setInstance($app);
        $app->instance('config', new Repository(['df' => ['scripting' => ['disable' => null]]]));
    }

    protected function tearDown(): void
    {
        Container::setInstance($this->previous);

        parent::tearDown();
    }

    protected function model($driverOptions, $class = MongoDbConfig::class)
    {
        $model = new $class();
        $model->setAttribute('host', 'mongo.example.com');
        $model->setAttribute('database', 'sales');
        $model->setAttribute('driver_options', $driverOptions);

        return $model;
    }

    protected static function autoEncryption()
    {
        return [
            'keyVaultNamespace' => 'encryption.__keyVault',
            'kmsProviders'      => ['local' => ['key' => str_repeat('A', 128)]],
            'extraOptions'      => ['cryptSharedLibPath' => '/opt/mongodb/lib/mongo_crypt_v1.so'],
        ];
    }

    public function testDriverOptionsUnchangedWhenSettingIsNotAll()
    {
        foreach ([null, 'python', '0'] as $setting) {
            config(['df.scripting.disable' => $setting]);
            $model = $this->model(['autoEncryption' => static::autoEncryption()]);
            $this->assertTrue($model->validate($model->getAttributes()));
            MongoDb::checkDriverOptions(['autoEncryption' => static::autoEncryption()]);
        }
    }

    public function testAutoEncryptionIsRefusedWhenAllScriptingIsDisabled()
    {
        config(['df.scripting.disable' => 'all']);

        foreach ([null, [], ['context' => ['ssl' => ['cafile' => '/etc/ssl/certs/ca-certificates.crt']]]] as $options) {
            $model = $this->model($options);
            $this->assertTrue($model->validate($model->getAttributes()));
            MongoDb::checkDriverOptions($options);
        }

        $message = 'The MongoDB driver option autoEncryption is not available while all scripting is disabled for ' .
            'this instance. Remove it from the driver options.';
        foreach (['autoEncryption', 'autoencryption'] as $key) {
            foreach ([MongoDbConfig::class, GridFsConfig::class] as $class) {
                $model = $this->model([$key => static::autoEncryption()], $class);
                try {
                    $model->validate($model->getAttributes());
                    $this->fail("refused on save: $class $key");
                } catch (ServiceUnavailableException $ex) {
                    $this->assertSame($message, $ex->getMessage());
                    $this->assertSame(503, $ex->getStatusCode());
                }
            }
            try {
                MongoDb::checkDriverOptions([$key => ['extraOptions' => ['mongocryptdSpawnPath' => '/usr/bin/mongocryptd']]]);
                $this->fail("refused on connect: $key");
            } catch (ServiceUnavailableException $ex) {
                $this->assertSame($message, $ex->getMessage());
            }
        }
    }

    public function testGridFsRefusesAutoEncryptionBeforeConnecting()
    {
        config(['df.scripting.disable' => 'all']);

        $this->expectException(ServiceUnavailableException::class);
        $this->expectExceptionMessage('The MongoDB driver option autoEncryption is not available');
        new GridFsSystem([
            'host'           => 'mongo.example.com',
            'database'       => 'files',
            'driver_options' => ['autoEncryption' => static::autoEncryption()],
        ], 'gridfs');
    }
}
