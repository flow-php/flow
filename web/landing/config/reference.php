<?php

// This file is auto-generated and is for apps only. Bundles SHOULD NOT rely on its content.

namespace Symfony\Component\DependencyInjection\Loader\Configurator;

use Symfony\Component\Config\Loader\ParamConfigurator as Param;

/**
 * This class provides array-shapes for configuring the services and bundles of an application.
 *
 * Services declared with the config() method below are autowired and autoconfigured by default.
 *
 * This is for apps only. Bundles SHOULD NOT use it.
 *
 * Example:
 *
 *     ```php
 *     // config/services.php
 *     namespace Symfony\Component\DependencyInjection\Loader\Configurator;
 *
 *     return App::config([
 *         'services' => [
 *             'App\\' => [
 *                 'resource' => '../src/',
 *             ],
 *         ],
 *     ]);
 *     ```
 *
 * @psalm-type ImportsConfig = list<string|array{
 *     resource: string,
 *     type?: string|null,
 *     ignore_errors?: bool|'not_found',
 * }>
 * @psalm-type ParametersConfig = array<string, scalar|\UnitEnum|array<scalar|\UnitEnum|array<mixed>|Param|null>|Param|null>
 * @psalm-type ArgumentsType = list<mixed>|array<string, mixed>
 * @psalm-type CallType = array<string, ArgumentsType>|array{0:string, 1?:ArgumentsType, 2?:bool}|array{method:string, arguments?:ArgumentsType, returns_clone?:bool}
 * @psalm-type TagsType = list<string|array<string, array<string, mixed>>> // arrays inside the list must have only one element, with the tag name as the key
 * @psalm-type CallbackType = string|array{0:string|ReferenceConfigurator,1:string}|\Closure|ReferenceConfigurator
 * @psalm-type DeprecationType = array{package: string, version: string, message?: string}
 * @psalm-type DefaultsType = array{
 *     public?: bool,
 *     tags?: TagsType,
 *     resource_tags?: TagsType,
 *     autowire?: bool,
 *     autoconfigure?: bool,
 *     bind?: array<string, mixed>,
 * }
 * @psalm-type InstanceofType = array{
 *     shared?: bool,
 *     lazy?: bool|string,
 *     public?: bool,
 *     factory?: CallbackType,
 *     properties?: array<string, mixed>,
 *     configurator?: CallbackType,
 *     calls?: list<CallType>,
 *     tags?: TagsType,
 *     resource_tags?: TagsType,
 *     autowire?: bool,
 *     bind?: array<string, mixed>,
 *     constructor?: string,
 * }
 * @psalm-type DefinitionType = array{
 *     class?: string,
 *     file?: string,
 *     parent?: string,
 *     shared?: bool,
 *     synthetic?: bool,
 *     lazy?: bool|string,
 *     public?: bool,
 *     abstract?: bool,
 *     deprecated?: DeprecationType,
 *     factory?: CallbackType,
 *     configurator?: CallbackType,
 *     arguments?: ArgumentsType,
 *     properties?: array<string, mixed>,
 *     calls?: list<CallType>,
 *     tags?: TagsType,
 *     resource_tags?: TagsType,
 *     decorates?: string,
 *     decorates_tag?: string,
 *     decoration_within?: string|list<string>,
 *     decoration_around?: string|list<string>,
 *     decoration_inner_name?: string,
 *     decoration_priority?: int,
 *     decoration_on_invalid?: 'exception'|'ignore'|null,
 *     autowire?: bool,
 *     autoconfigure?: bool,
 *     bind?: array<string, mixed>,
 *     constructor?: string,
 *     from_callable?: CallbackType,
 * }
 * @psalm-type AliasType = string|array{
 *     alias: string,
 *     public?: bool,
 *     deprecated?: DeprecationType,
 * }
 * @psalm-type PrototypeType = array{
 *     resource: string,
 *     namespace?: string,
 *     exclude?: string|list<string>,
 *     parent?: string,
 *     shared?: bool,
 *     lazy?: bool|string,
 *     public?: bool,
 *     abstract?: bool,
 *     deprecated?: DeprecationType,
 *     factory?: CallbackType,
 *     arguments?: ArgumentsType,
 *     properties?: array<string, mixed>,
 *     configurator?: CallbackType,
 *     calls?: list<CallType>,
 *     tags?: TagsType,
 *     resource_tags?: TagsType,
 *     autowire?: bool,
 *     autoconfigure?: bool,
 *     bind?: array<string, mixed>,
 *     constructor?: string,
 * }
 * @psalm-type StackType = array{
 *     stack: list<DefinitionType|AliasType|PrototypeType|array<class-string, ArgumentsType|null>>,
 *     public?: bool,
 *     deprecated?: DeprecationType,
 *     decorates?: string,
 *     decorates_tag?: string,
 *     decoration_within?: string|list<string>,
 *     decoration_around?: string|list<string>,
 *     decoration_inner_name?: string,
 *     decoration_priority?: int,
 *     decoration_on_invalid?: 'exception'|'ignore'|null,
 * }
 * @psalm-type ServicesConfig = array{
 *     _defaults?: DefaultsType,
 *     _instanceof?: array<class-string, InstanceofType>,
 *     ...<string, DefinitionType|AliasType|PrototypeType|StackType|ArgumentsType|null>
 * }
 * @psalm-type ExtensionType = array<mixed>|scalar|\UnitEnum|Param|null
 * @psalm-type FrameworkConfig = array{
 *     secret?: scalar|Param|null,
 *     http_method_override?: bool|Param, // Set true to enable support for the '_method' request parameter to determine the intended HTTP method on POST requests. // Default: false
 *     allowed_http_method_override?: null|list<string|Param>,
 *     trust_x_sendfile_type_header?: scalar|Param|null, // Set true to enable support for xsendfile in binary file responses. // Default: "%env(bool:default::SYMFONY_TRUST_X_SENDFILE_TYPE_HEADER)%"
 *     ide?: scalar|Param|null, // Default: "%env(default::SYMFONY_IDE)%"
 *     test?: bool|Param,
 *     default_locale?: scalar|Param|null, // Default: "en"
 *     set_locale_from_accept_language?: bool|Param, // Whether to use the Accept-Language HTTP header to set the Request locale (only when the "_locale" request attribute is not passed). // Default: false
 *     set_content_language_from_locale?: bool|Param, // Whether to set the Content-Language HTTP header on the Response using the Request locale. // Default: false
 *     enabled_locales?: list<scalar|Param|null>,
 *     trusted_hosts?: Param|string|list<scalar|Param|null>,
 *     trusted_proxies?: mixed, // Default: ["%env(default::SYMFONY_TRUSTED_PROXIES)%"]
 *     trusted_headers?: Param|string|list<scalar|Param|null>,
 *     error_controller?: scalar|Param|null, // Default: "error_controller"
 *     handle_all_throwables?: bool|Param, // HttpKernel will handle all kinds of \Throwable. // Default: true
 *     csrf_protection?: bool|array{
 *         enabled?: scalar|Param|null, // Default: null
 *         stateless_token_ids?: list<scalar|Param|null>,
 *         check_header?: scalar|Param|null, // Whether to check the CSRF token in a header in addition to a cookie when using stateless protection. // Default: false
 *         cookie_name?: scalar|Param|null, // The name of the cookie to use when using stateless protection. // Default: "csrf-token"
 *     },
 *     form?: bool|array{ // Form configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         csrf_protection?: bool|array{
 *             enabled?: scalar|Param|null, // Default: null
 *             token_id?: scalar|Param|null, // Default: null
 *             field_name?: scalar|Param|null, // Default: "_token"
 *             field_attr?: array<string, scalar|Param|null>,
 *         },
 *     },
 *     http_cache?: bool|array{ // HTTP cache configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         debug?: bool|Param, // Default: "%kernel.debug%"
 *         trace_level?: "none"|"short"|"full"|Param,
 *         trace_header?: scalar|Param|null,
 *         default_ttl?: int|Param,
 *         private_headers?: list<scalar|Param|null>,
 *         skip_response_headers?: list<scalar|Param|null>,
 *         allow_reload?: bool|Param,
 *         allow_revalidate?: bool|Param,
 *         stale_while_revalidate?: int|Param,
 *         stale_if_error?: int|Param,
 *         terminate_on_cache_hit?: bool|Param, // Deprecated: Setting the "framework.http_cache.terminate_on_cache_hit.terminate_on_cache_hit" configuration option is deprecated. It will be removed in version 9.0.
 *     },
 *     esi?: bool|array{ // ESI configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *     },
 *     ssi?: bool|array{ // SSI configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *     },
 *     fragments?: bool|array{ // Fragments configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         hinclude_default_template?: scalar|Param|null, // Default: null
 *         path?: scalar|Param|null, // Default: "/_fragment"
 *     },
 *     profiler?: bool|array{ // Profiler configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         collect?: bool|Param, // Default: true
 *         collect_parameter?: scalar|Param|null, // The name of the parameter to use to enable or disable collection on a per request basis. // Default: null
 *         only_exceptions?: bool|Param, // Default: false
 *         only_main_requests?: bool|Param, // Default: false
 *         dsn?: scalar|Param|null, // Default: "file:%kernel.cache_dir%/profiler"
 *         collect_serializer_data?: true|Param, // Deprecated: Setting the "framework.profiler.collect_serializer_data.collect_serializer_data" configuration option is deprecated. It will be removed in version 9.0. // Default: true
 *     },
 *     workflows?: bool|array{
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         workflows?: array<string, array{ // Default: []
 *             audit_trail?: bool|array{
 *                 enabled?: bool|Param, // Resolved at compile time // Default: false
 *             },
 *             type?: "workflow"|"state_machine"|Param, // Default: "state_machine"
 *             marking_store?: array{
 *                 type?: "method"|Param,
 *                 property?: scalar|Param|null,
 *                 service?: scalar|Param|null,
 *             },
 *             supports?: Param|string|list<scalar|Param|null>,
 *             definition_validators?: list<scalar|Param|null>,
 *             support_strategy?: scalar|Param|null,
 *             initial_marking?: \BackedEnum|Param|string|list<scalar|Param|null>,
 *             events_to_dispatch?: null|list<string|Param>,
 *             places?: Param|string|list<array{ // Default: []
 *                 name?: scalar|Param|null,
 *                 metadata?: array<string, mixed>,
 *             }>,
 *             transitions?: list<array{ // Default: []
 *                 name?: string|Param,
 *                 guard?: string|Param, // An expression to block the transition.
 *                 from?: \BackedEnum|Param|string|list<array{ // Default: []
 *                     place?: string|Param,
 *                     weight?: int|Param, // Default: 1
 *                 }>,
 *                 to?: \BackedEnum|Param|string|list<array{ // Default: []
 *                     place?: string|Param,
 *                     weight?: int|Param, // Default: 1
 *                 }>,
 *                 weight?: int|Param, // Default: 1
 *                 metadata?: array<string, mixed>,
 *             }>,
 *             metadata?: array<string, mixed>,
 *         }>,
 *     },
 *     router?: bool|array{ // Router configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         resource?: scalar|Param|null,
 *         type?: scalar|Param|null,
 *         default_uri?: scalar|Param|null, // The default URI used to generate URLs in a non-HTTP context. // Default: null
 *         http_port?: scalar|Param|null, // Default: 80
 *         https_port?: scalar|Param|null, // Default: 443
 *         strict_requirements?: scalar|Param|null, // set to true to throw an exception when a parameter does not match the requirements set to false to disable exceptions when a parameter does not match the requirements (and return null instead) set to null to disable parameter checks against requirements 'true' is the preferred configuration in development mode, while 'false' or 'null' might be preferred in production // Default: true
 *         utf8?: bool|Param, // Default: true
 *     },
 *     session?: bool|array{ // Session configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         storage_factory_id?: scalar|Param|null, // Default: "session.storage.factory.native"
 *         handler_id?: scalar|Param|null, // Defaults to using the native session handler, or to the native *file* session handler if "save_path" is not null.
 *         name?: scalar|Param|null,
 *         cookie_lifetime?: scalar|Param|null,
 *         cookie_path?: scalar|Param|null,
 *         cookie_domain?: scalar|Param|null,
 *         cookie_secure?: true|false|"auto"|Param, // Default: "auto"
 *         cookie_httponly?: bool|Param, // Default: true
 *         cookie_samesite?: null|"lax"|"strict"|"none"|Param, // Default: "lax"
 *         use_cookies?: bool|Param,
 *         gc_divisor?: scalar|Param|null,
 *         gc_probability?: scalar|Param|null,
 *         gc_maxlifetime?: scalar|Param|null,
 *         save_path?: scalar|Param|null, // Defaults to "%kernel.share_dir%/sessions" if the "handler_id" option is not null.
 *         metadata_update_threshold?: int|Param, // Seconds to wait between 2 session metadata updates. // Default: 0
 *     },
 *     request?: bool|array{ // Request configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         formats?: array<string, Param|string|list<scalar|Param|null>>,
 *     },
 *     assets?: bool|array{ // Assets configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: true
 *         strict_mode?: bool|Param, // Throw an exception if an entry is missing from the manifest.json. // Default: false
 *         version_strategy?: scalar|Param|null, // Default: null
 *         version?: scalar|Param|null, // Default: null
 *         version_format?: scalar|Param|null, // Default: "%%s?%%s"
 *         json_manifest_path?: scalar|Param|null, // Default: null
 *         base_path?: scalar|Param|null, // Default: ""
 *         base_urls?: Param|string|list<scalar|Param|null>,
 *         packages?: array<string, array{ // Default: []
 *             strict_mode?: bool|Param, // Throw an exception if an entry is missing from the manifest.json. // Default: false
 *             version_strategy?: scalar|Param|null, // Default: null
 *             version?: scalar|Param|null,
 *             version_format?: scalar|Param|null, // Default: null
 *             json_manifest_path?: scalar|Param|null, // Default: null
 *             base_path?: scalar|Param|null, // Default: ""
 *             base_urls?: Param|string|list<scalar|Param|null>,
 *         }>,
 *     },
 *     asset_mapper?: bool|array{ // Asset Mapper configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: true
 *         paths?: Param|string|array<string, scalar|Param|null>,
 *         excluded_patterns?: list<scalar|Param|null>,
 *         exclude_dotfiles?: bool|Param, // If true, any files starting with "." will be excluded from the asset mapper. // Default: true
 *         server?: bool|Param, // If true, a "dev server" will return the assets from the public directory (true in "debug" mode only by default). // Default: true
 *         public_prefix?: scalar|Param|null, // The public path where the assets will be written to (and served from when "server" is true). // Default: "/assets/"
 *         missing_import_mode?: "strict"|"warn"|"ignore"|Param, // Behavior if an asset cannot be found when imported from JavaScript or CSS files - e.g. "import './non-existent.js'". "strict" means an exception is thrown, "warn" means a warning is logged, "ignore" means the import is left as-is. // Default: "warn"
 *         extensions?: array<string, scalar|Param|null>,
 *         importmap_path?: scalar|Param|null, // The path of the importmap.php file. // Default: "%kernel.project_dir%/importmap.php"
 *         importmap_polyfill?: scalar|Param|null, // The importmap name that will be used to load the polyfill. Set to false to disable. // Default: "es-module-shims"
 *         importmap_script_attributes?: array<string, scalar|Param|null>,
 *         vendor_dir?: scalar|Param|null, // The directory to store JavaScript vendors. // Default: "%kernel.project_dir%/assets/vendor"
 *         precompress?: bool|array{ // Precompress assets with Brotli, Zstandard and gzip.
 *             enabled?: bool|Param, // Resolved at compile time // Default: false
 *             formats?: list<scalar|Param|null>,
 *             extensions?: list<scalar|Param|null>,
 *         },
 *     },
 *     translator?: bool|array{ // Translator configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: true
 *         fallbacks?: Param|string|list<scalar|Param|null>,
 *         logging?: bool|Param, // Default: false
 *         formatter?: scalar|Param|null, // Default: "translator.formatter.default"
 *         cache_dir?: scalar|Param|null, // Default: "%kernel.cache_dir%/translations"
 *         default_path?: scalar|Param|null, // The default path used to load translations. // Default: "%kernel.project_dir%/translations"
 *         paths?: list<scalar|Param|null>,
 *         pseudo_localization?: bool|array{
 *             enabled?: bool|Param, // Resolved at compile time // Default: false
 *             accents?: bool|Param, // Default: true
 *             expansion_factor?: float|Param, // Default: 1.0
 *             brackets?: bool|Param, // Default: true
 *             parse_html?: bool|Param, // Default: false
 *             localizable_html_attributes?: list<scalar|Param|null>,
 *         },
 *         providers?: array<string, array{ // Default: []
 *             dsn?: scalar|Param|null,
 *             domains?: list<scalar|Param|null>,
 *             locales?: list<scalar|Param|null>,
 *         }>,
 *         globals?: array<string, Param|string|array{ // Default: []
 *             value?: mixed,
 *             message?: string|Param,
 *             parameters?: array<string, scalar|Param|null>,
 *             domain?: string|Param,
 *         }>,
 *     },
 *     validation?: bool|array{ // Validation configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         enable_attributes?: bool|Param, // Default: true
 *         static_method?: Param|string|list<scalar|Param|null>,
 *         translation_domain?: scalar|Param|null, // Default: "validators"
 *         email_validation_mode?: "html5"|"html5-allow-no-tld"|"strict"|Param, // Default: "html5"
 *         mapping?: array{
 *             paths?: list<scalar|Param|null>,
 *         },
 *         not_compromised_password?: bool|array{
 *             enabled?: bool|Param, // When disabled, compromised passwords will be accepted as valid. // Resolved at compile time // Default: true
 *             endpoint?: scalar|Param|null, // API endpoint for the NotCompromisedPassword Validator. // Default: null
 *         },
 *         disable_translation?: bool|Param, // Default: false
 *         property_metadata_existence_check?: bool|Param, // When enabled, validateProperty() and validatePropertyValue() throw an exception if no metadata is found for the given property. // Default: false
 *         auto_mapping?: array<string, array{ // Default: []
 *             services?: list<scalar|Param|null>,
 *         }>,
 *     },
 *     serializer?: bool|array{ // Serializer configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         enable_attributes?: bool|Param, // Default: true
 *         name_converter?: scalar|Param|null,
 *         circular_reference_handler?: scalar|Param|null,
 *         max_depth_handler?: scalar|Param|null,
 *         mapping?: array{
 *             paths?: list<scalar|Param|null>,
 *         },
 *         default_context?: array<string, mixed>,
 *         named_serializers?: array<string, array{ // Default: []
 *             name_converter?: scalar|Param|null,
 *             default_context?: array<string, mixed>,
 *             include_built_in_normalizers?: bool|Param, // Whether to include the built-in normalizers // Default: true
 *             include_built_in_encoders?: bool|Param, // Whether to include the built-in encoders // Default: true
 *         }>,
 *     },
 *     property_access?: bool|array{ // Property access configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         magic_call?: bool|Param, // Default: false
 *         magic_get?: bool|Param, // Default: true
 *         magic_set?: bool|Param, // Default: true
 *         throw_exception_on_invalid_index?: bool|Param, // Default: false
 *         throw_exception_on_invalid_property_path?: bool|Param, // Default: true
 *     },
 *     type_info?: bool|array{ // Type info configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         aliases?: array<string, scalar|Param|null>,
 *     },
 *     property_info?: bool|array{ // Property info configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         with_constructor_extractor?: bool|Param, // Registers the constructor extractor. // Default: true
 *     },
 *     cache?: array{ // Cache configuration
 *         prefix_seed?: scalar|Param|null, // Used to namespace cache keys when using several apps with the same shared backend. // Default: "_%kernel.project_dir%.%kernel.container_class%"
 *         app?: scalar|Param|null, // App related cache pools configuration. // Default: "cache.adapter.filesystem"
 *         system?: scalar|Param|null, // System related cache pools configuration. // Default: "cache.adapter.system"
 *         directory?: scalar|Param|null, // Default: "%kernel.share_dir%/pools/app"
 *         default_psr6_provider?: scalar|Param|null,
 *         default_redis_provider?: scalar|Param|null, // Default: "redis://localhost"
 *         default_valkey_provider?: scalar|Param|null, // Default: "valkey://localhost"
 *         default_memcached_provider?: scalar|Param|null, // Default: "memcached://localhost"
 *         default_doctrine_dbal_provider?: scalar|Param|null, // Default: "database_connection"
 *         default_pdo_provider?: scalar|Param|null, // Default: null
 *         pools?: array<string, array{ // Default: []
 *             adapters?: Param|string|list<scalar|Param|null>,
 *             tags?: scalar|Param|null, // Default: null
 *             public?: bool|Param, // Default: false
 *             default_lifetime?: scalar|Param|null, // Default lifetime of the pool.
 *             provider?: scalar|Param|null, // Overwrite the setting from the default provider for this adapter.
 *             early_expiration_message_bus?: scalar|Param|null,
 *             clearer?: scalar|Param|null,
 *             marshaller?: scalar|Param|null, // The marshaller service to use for this pool.
 *         }>,
 *     },
 *     php_errors?: array{ // PHP errors handling configuration
 *         log?: mixed, // Use the application logger instead of the PHP logger for logging PHP errors. // Default: true
 *         throw?: bool|Param, // Throw PHP errors as \ErrorException instances. // Default: true
 *     },
 *     exceptions?: array<string, array{ // Default: []
 *         log_level?: scalar|Param|null, // The level of log message. Null to let Symfony decide. // Default: null
 *         status_code?: scalar|Param|null, // The status code of the response. Null or 0 to let Symfony decide. // Default: null
 *         log_channel?: scalar|Param|null, // The channel of log message. Null to let Symfony decide. // Default: null
 *     }>,
 *     web_link?: bool|array{ // Web links configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *     },
 *     lock?: Param|bool|string|array{ // Lock configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         resources?: Param|string|array<string, Param|string|list<scalar|Param|null>>,
 *     },
 *     semaphore?: Param|bool|string|array{ // Semaphore configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         resources?: Param|string|array<string, scalar|Param|null>,
 *     },
 *     messenger?: bool|array{ // Messenger configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         routing?: array<string, Param|string|list<scalar|Param|null>>,
 *         serializer?: array{
 *             default_serializer?: scalar|Param|null, // Service id to use as the default serializer for the transports. // Default: "messenger.transport.native_php_serializer"
 *             symfony_serializer?: array{
 *                 format?: scalar|Param|null, // Serialization format for the messenger.transport.symfony_serializer service (which is not the serializer used by default). // Default: "json"
 *                 context?: array<string, mixed>,
 *             },
 *         },
 *         transports?: array<string, Param|string|array{ // Default: []
 *             dsn?: scalar|Param|null,
 *             serializer?: scalar|Param|null, // Service id of a custom serializer to use. // Default: null
 *             options?: array<string, mixed>,
 *             failure_transport?: scalar|Param|null, // Transport name to send failed messages to (after all retries have failed). // Default: null
 *             retry_strategy?: Param|string|array{
 *                 service?: scalar|Param|null, // Service id to override the retry strategy entirely. // Default: null
 *                 max_retries?: int|Param, // Default: 3
 *                 delay?: int|Param, // Time in ms to delay (or the initial value when multiplier is used). // Default: 1000
 *                 multiplier?: float|Param, // If greater than 1, delay will grow exponentially for each retry: this delay = (delay * (multiple ^ retries)). // Default: 2
 *                 max_delay?: int|Param, // Max time in ms that a retry should ever be delayed (0 = infinite). // Default: 0
 *                 jitter?: float|Param, // Randomness to apply to the delay (between 0 and 1). // Default: 0.1
 *             },
 *             rate_limiter?: scalar|Param|null, // Rate limiter name to use when processing messages. // Default: null
 *         }>,
 *         failure_transport?: scalar|Param|null, // Transport name to send failed messages to (after all retries have failed). // Default: null
 *         stop_worker_on_signals?: Param|int|string|list<scalar|Param|null>,
 *         default_bus?: scalar|Param|null, // Default: null
 *         buses?: array<string, array{ // Default: {"messenger.bus.default":{"default_middleware":{"enabled":true,"allow_no_handlers":false,"allow_no_senders":true},"middleware":[]}}
 *             default_middleware?: Param|bool|string|array{
 *                 enabled?: bool|Param, // Resolved at compile time // Default: true
 *                 allow_no_handlers?: bool|Param, // Default: false
 *                 allow_no_senders?: bool|Param, // Default: true
 *             },
 *             middleware?: Param|string|list<Param|string|array{ // Default: []
 *                 id?: scalar|Param|null,
 *                 arguments?: list<mixed>,
 *             }>,
 *         }>,
 *     },
 *     scheduler?: bool|array{ // Scheduler configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *     },
 *     disallow_search_engine_index?: bool|Param, // Enabled by default when debug is enabled. // Default: true
 *     http_client?: bool|array{ // HTTP Client configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: true
 *         max_host_connections?: int|Param, // The maximum number of connections to a single host.
 *         default_options?: array{
 *             headers?: array<string, mixed>,
 *             vars?: array<string, mixed>,
 *             max_redirects?: int|Param, // The maximum number of redirects to follow.
 *             http_version?: scalar|Param|null, // The default HTTP version, typically 1.1 or 2.0, leave to null for the best version.
 *             resolve?: array<string, scalar|Param|null>,
 *             proxy?: scalar|Param|null, // The URL of the proxy to pass requests through or null for automatic detection.
 *             no_proxy?: scalar|Param|null, // A comma separated list of hosts that do not require a proxy to be reached.
 *             timeout?: float|Param, // The idle timeout, defaults to the "default_socket_timeout" ini parameter.
 *             max_duration?: float|Param, // The maximum execution time for the request+response as a whole.
 *             bindto?: scalar|Param|null, // A network interface name, IP address, a host name or a UNIX socket to bind to.
 *             verify_peer?: bool|Param, // Indicates if the peer should be verified in a TLS context.
 *             verify_host?: bool|Param, // Indicates if the host should exist as a certificate common name.
 *             cafile?: scalar|Param|null, // A certificate authority file.
 *             capath?: scalar|Param|null, // A directory that contains multiple certificate authority files.
 *             local_cert?: scalar|Param|null, // A PEM formatted certificate file.
 *             local_pk?: scalar|Param|null, // A private key file.
 *             passphrase?: scalar|Param|null, // The passphrase used to encrypt the "local_pk" file.
 *             ciphers?: scalar|Param|null, // A list of TLS ciphers separated by colons, commas or spaces (e.g. "RC3-SHA:TLS13-AES-128-GCM-SHA256"...)
 *             peer_fingerprint?: array{ // Associative array: hashing algorithm => hash(es).
 *                 sha1?: mixed,
 *                 pin-sha256?: mixed,
 *                 md5?: mixed,
 *             },
 *             crypto_method?: scalar|Param|null, // The minimum version of TLS to accept; must be one of STREAM_CRYPTO_METHOD_TLSv*_CLIENT constants.
 *             extra?: array<string, mixed>,
 *             rate_limiter?: scalar|Param|null, // Rate limiter name to use for throttling requests. // Default: null
 *             caching?: bool|array{ // Caching configuration.
 *                 enabled?: bool|Param, // Resolved at compile time // Default: false
 *                 cache_pool?: string|Param, // The taggable cache pool to use for storing the responses. // Default: "cache.http_client"
 *                 shared?: bool|Param, // Indicates whether the cache is shared (public) or private. // Default: true
 *                 max_ttl?: int|Param, // The maximum TTL (in seconds) allowed for cached responses. // Default: 86400
 *             },
 *             retry_failed?: bool|array{
 *                 enabled?: bool|Param, // Resolved at compile time // Default: false
 *                 retry_strategy?: scalar|Param|null, // service id to override the retry strategy. // Default: null
 *                 http_codes?: Param|int|string|array<string, array{ // Default: []
 *                     code?: int|Param,
 *                     methods?: Param|string|list<string|Param>,
 *                 }>,
 *                 max_retries?: int|Param, // Default: 3
 *                 delay?: int|Param, // Time in ms to delay (or the initial value when multiplier is used). // Default: 1000
 *                 multiplier?: float|Param, // If greater than 1, delay will grow exponentially for each retry: delay * (multiple ^ retries). // Default: 2
 *                 max_delay?: int|Param, // Max time in ms that a retry should ever be delayed (0 = infinite). // Default: 0
 *                 jitter?: float|Param, // Randomness in percent (between 0 and 1) to apply to the delay. // Default: 0.1
 *             },
 *         },
 *         mock_response_factory?: scalar|Param|null, // `true` to always return empty 200 responses, or the id of the service to use to generate mock responses - which should be either an invokable or an iterable.
 *         scoped_clients?: array<string, Param|string|array{ // Default: []
 *             scope?: scalar|Param|null, // The regular expression that the request URL must match before adding the other options. When none is provided, the base URI is used instead. The regular expression should end with a "/", for example "https://api\.github\.com/", so that it doesn't match other hosts.
 *             base_uri?: scalar|Param|null, // The URI to resolve relative URLs, following rules in RFC 3985, section 2.
 *             auth_basic?: scalar|Param|null, // An HTTP Basic authentication "username:password".
 *             auth_bearer?: scalar|Param|null, // A token enabling HTTP Bearer authorization.
 *             auth_ntlm?: scalar|Param|null, // A "username:password" pair to use Microsoft NTLM authentication (requires the cURL extension).
 *             query?: array<string, scalar|Param|null>,
 *             headers?: array<string, mixed>,
 *             max_redirects?: int|Param, // The maximum number of redirects to follow.
 *             http_version?: scalar|Param|null, // The default HTTP version, typically 1.1 or 2.0, leave to null for the best version.
 *             resolve?: array<string, scalar|Param|null>,
 *             proxy?: scalar|Param|null, // The URL of the proxy to pass requests through or null for automatic detection.
 *             no_proxy?: scalar|Param|null, // A comma separated list of hosts that do not require a proxy to be reached.
 *             timeout?: float|Param, // The idle timeout, defaults to the "default_socket_timeout" ini parameter.
 *             max_duration?: float|Param, // The maximum execution time for the request+response as a whole.
 *             bindto?: scalar|Param|null, // A network interface name, IP address, a host name or a UNIX socket to bind to.
 *             verify_peer?: bool|Param, // Indicates if the peer should be verified in a TLS context.
 *             verify_host?: bool|Param, // Indicates if the host should exist as a certificate common name.
 *             cafile?: scalar|Param|null, // A certificate authority file.
 *             capath?: scalar|Param|null, // A directory that contains multiple certificate authority files.
 *             local_cert?: scalar|Param|null, // A PEM formatted certificate file.
 *             local_pk?: scalar|Param|null, // A private key file.
 *             passphrase?: scalar|Param|null, // The passphrase used to encrypt the "local_pk" file.
 *             ciphers?: scalar|Param|null, // A list of TLS ciphers separated by colons, commas or spaces (e.g. "RC3-SHA:TLS13-AES-128-GCM-SHA256"...).
 *             peer_fingerprint?: array{ // Associative array: hashing algorithm => hash(es).
 *                 sha1?: mixed,
 *                 pin-sha256?: mixed,
 *                 md5?: mixed,
 *             },
 *             crypto_method?: scalar|Param|null, // The minimum version of TLS to accept; must be one of STREAM_CRYPTO_METHOD_TLSv*_CLIENT constants.
 *             mock_response_factory?: scalar|Param|null, // `true` to always return empty 200 responses, `false` to disable mocking, or the id of the service to use to generate mock responses (invokable or iterable).
 *             extra?: array<string, mixed>,
 *             rate_limiter?: scalar|Param|null, // Rate limiter name to use for throttling requests. // Default: null
 *             caching?: bool|array{ // Caching configuration.
 *                 enabled?: bool|Param, // Resolved at compile time // Default: false
 *                 cache_pool?: string|Param, // The taggable cache pool to use for storing the responses. // Default: "cache.http_client"
 *                 shared?: bool|Param, // Indicates whether the cache is shared (public) or private. // Default: true
 *                 max_ttl?: int|Param, // The maximum TTL (in seconds) allowed for cached responses. // Default: 86400
 *             },
 *             retry_failed?: bool|array{
 *                 enabled?: bool|Param, // Resolved at compile time // Default: false
 *                 retry_strategy?: scalar|Param|null, // service id to override the retry strategy. // Default: null
 *                 http_codes?: Param|int|string|array<string, array{ // Default: []
 *                     code?: int|Param,
 *                     methods?: Param|string|list<string|Param>,
 *                 }>,
 *                 max_retries?: int|Param, // Default: 3
 *                 delay?: int|Param, // Time in ms to delay (or the initial value when multiplier is used). // Default: 1000
 *                 multiplier?: float|Param, // If greater than 1, delay will grow exponentially for each retry: delay * (multiple ^ retries). // Default: 2
 *                 max_delay?: int|Param, // Max time in ms that a retry should ever be delayed (0 = infinite). // Default: 0
 *                 jitter?: float|Param, // Randomness in percent (between 0 and 1) to apply to the delay. // Default: 0.1
 *             },
 *         }>,
 *     },
 *     mailer?: bool|array{ // Mailer configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         message_bus?: scalar|Param|null, // The message bus to use. Defaults to the default bus if the Messenger component is installed. // Default: null
 *         dsn?: scalar|Param|null, // Default: null
 *         transports?: array<string, scalar|Param|null>,
 *         envelope?: array{ // Mailer Envelope configuration
 *             sender?: scalar|Param|null,
 *             recipients?: Param|string|list<scalar|Param|null>,
 *             allowed_recipients?: Param|string|list<scalar|Param|null>,
 *         },
 *         headers?: array<string, Param|string|array{ // Default: []
 *             value?: mixed,
 *         }>,
 *         dkim_signer?: bool|array{ // DKIM signer configuration
 *             enabled?: bool|Param, // Resolved at compile time // Default: false
 *             key?: scalar|Param|null, // Key content, or path to key (in PEM format with the `file://` prefix) // Default: ""
 *             domain?: scalar|Param|null, // Default: ""
 *             select?: scalar|Param|null, // Default: ""
 *             passphrase?: scalar|Param|null, // The private key passphrase // Default: ""
 *             options?: array<string, mixed>,
 *         },
 *         smime_signer?: bool|array{ // S/MIME signer configuration
 *             enabled?: bool|Param, // Resolved at compile time // Default: false
 *             key?: scalar|Param|null, // Path to key (in PEM format) // Default: ""
 *             certificate?: scalar|Param|null, // Path to certificate (in PEM format without the `file://` prefix) // Default: ""
 *             passphrase?: scalar|Param|null, // The private key passphrase // Default: null
 *             extra_certificates?: scalar|Param|null, // Default: null
 *             sign_options?: int|Param, // Default: null
 *         },
 *         smime_encrypter?: bool|array{ // S/MIME encrypter configuration
 *             enabled?: bool|Param, // Resolved at compile time // Default: false
 *             repository?: scalar|Param|null, // S/MIME certificate repository service. This service shall implement the `Symfony\Component\Mailer\EventListener\SmimeCertificateRepositoryInterface`. // Default: ""
 *             cipher?: int|Param, // A set of algorithms used to encrypt the message // Default: null
 *         },
 *     },
 *     secrets?: bool|array{
 *         enabled?: bool|Param, // Resolved at compile time // Default: true
 *         vault_directory?: scalar|Param|null, // Default: "%kernel.project_dir%/config/secrets/%kernel.runtime_environment%"
 *         local_dotenv_file?: scalar|Param|null, // Default: "%kernel.project_dir%/.env.%kernel.environment%.local"
 *         decryption_env_var?: scalar|Param|null, // Default: "base64:default::SYMFONY_DECRYPTION_SECRET"
 *     },
 *     notifier?: bool|array{ // Notifier configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         message_bus?: scalar|Param|null, // The message bus to use. Defaults to the default bus if the Messenger component is installed. // Default: null
 *         chatter_transports?: array<string, scalar|Param|null>,
 *         texter_transports?: array<string, scalar|Param|null>,
 *         notification_on_failed_messages?: bool|Param, // Default: false
 *         channel_policy?: array<string, Param|string|list<scalar|Param|null>>,
 *         admin_recipients?: list<array{ // Default: []
 *             email?: scalar|Param|null,
 *             phone?: scalar|Param|null, // Default: ""
 *         }>,
 *     },
 *     rate_limiter?: bool|array{ // Rate limiter configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         limiters?: array<string, array{ // Default: []
 *             lock_factory?: scalar|Param|null, // The service ID of the lock factory used by this limiter (or null to disable locking). // Default: "auto"
 *             cache_pool?: scalar|Param|null, // The cache pool to use for storing the current limiter state. // Default: "cache.rate_limiter"
 *             storage_service?: scalar|Param|null, // The service ID of a custom storage implementation, this precedes any configured "cache_pool". // Default: null
 *             policy?: "fixed_window"|"token_bucket"|"sliding_window"|"compound"|"no_limit"|Param, // The algorithm to be used by this limiter.
 *             limiters?: Param|string|list<scalar|Param|null>,
 *             limit?: int|Param, // The maximum allowed hits in a fixed interval or burst.
 *             interval?: scalar|Param|null, // Configures the fixed interval if "policy" is set to "fixed_window" or "sliding_window". The value must be a number followed by "second", "minute", "hour", "day", "week" or "month" (or their plural equivalent).
 *             rate?: array{ // Configures the fill rate if "policy" is set to "token_bucket".
 *                 interval?: scalar|Param|null, // Configures the rate interval. The value must be a number followed by "second", "minute", "hour", "day", "week" or "month" (or their plural equivalent).
 *                 amount?: int|Param, // Amount of tokens to add each interval. // Default: 1
 *             },
 *             anchor_at?: scalar|Param|null, // Aligns the "fixed_window" policy to a calendar (e.g. "2024-01-05 00:00:00 UTC" combined with `interval: 1 month` resets the counter on the 5th of each month). UTC if not specified. // Default: null
 *         }>,
 *     },
 *     uid?: bool|array{ // Uid configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         default_uuid_version?: 7|6|4|1|Param, // Default: 7
 *         name_based_uuid_version?: 5|3|Param, // Default: 5
 *         name_based_uuid_namespace?: scalar|Param|null,
 *         time_based_uuid_version?: 7|6|1|Param, // Default: 7
 *         time_based_uuid_node?: scalar|Param|null,
 *         uuid47_secret?: scalar|Param|null, // A high-entropy secret used by the "uuid47_transformer" service. Defaults to "kernel.secret". // Default: null
 *     },
 *     html_sanitizer?: bool|array{ // HtmlSanitizer configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         sanitizers?: array<string, array{ // Default: []
 *             default_action?: "drop"|"block"|"allow"|Param, // Defines how the sanitizer must behave by default.
 *             allow_safe_elements?: bool|Param, // Allows "safe" elements and attributes. // Default: false
 *             allow_static_elements?: bool|Param, // Allows all static elements and attributes from the W3C Sanitizer API standard. // Default: false
 *             allow_elements?: array<string, mixed>,
 *             block_elements?: Param|string|list<string|Param>,
 *             drop_elements?: Param|string|list<string|Param>,
 *             allow_attributes?: array<string, mixed>,
 *             drop_attributes?: array<string, mixed>,
 *             force_attributes?: array<string, array<string, string|Param>>,
 *             force_https_urls?: bool|Param, // Transforms URLs using the HTTP scheme to use the HTTPS scheme instead. // Default: false
 *             allowed_link_schemes?: Param|string|list<string|Param>,
 *             allowed_link_hosts?: Param|null|string|list<string|Param>,
 *             allow_relative_links?: bool|Param, // Allows relative URLs to be used in links href attributes. // Default: false
 *             allowed_media_schemes?: Param|string|list<string|Param>,
 *             allowed_media_hosts?: Param|null|string|list<string|Param>,
 *             allow_relative_medias?: bool|Param, // Allows relative URLs to be used in media source attributes (img, audio, video, ...). // Default: false
 *             with_attribute_sanitizers?: Param|string|list<string|Param>,
 *             without_attribute_sanitizers?: Param|string|list<string|Param>,
 *             max_input_length?: int|Param, // The maximum length allowed for the sanitized input. // Default: 0
 *         }>,
 *     },
 *     webhook?: bool|array{ // Webhook configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         message_bus?: scalar|Param|null, // The message bus to use. // Default: "messenger.default_bus"
 *         event_header_name?: scalar|Param|null, // Default: "Webhook-Event"
 *         id_header_name?: scalar|Param|null, // Default: "Webhook-Id"
 *         signature_header_name?: scalar|Param|null, // Default: "Webhook-Signature"
 *         signing_algorithm?: scalar|Param|null, // Default: "sha256"
 *         routing?: array<string, array{ // Default: []
 *             service?: scalar|Param|null,
 *             secret?: scalar|Param|null, // The secret used to verify incoming request signatures. It must be set in production: with an empty value, depending on the parser, requests from any sender are accepted or every request is rejected. // Default: ""
 *         }>,
 *     },
 *     remote_event?: bool|array{ // RemoteEvent configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *     },
 *     json_streamer?: bool|array{ // JSON streamer configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         default_options?: array{
 *             include_null_properties?: bool|Param, // Encode the properties with null value // Default: false
 *             ...<string, mixed>
 *         },
 *     },
 * }
 * @psalm-type TwigConfig = array{
 *     form_themes?: list<scalar|Param|null>,
 *     globals?: array<string, array{ // Default: []
 *         id?: scalar|Param|null,
 *         type?: scalar|Param|null,
 *         value?: mixed,
 *         ...<string, mixed>
 *     }>,
 *     autoescape_service?: scalar|Param|null, // Default: null
 *     autoescape_service_method?: scalar|Param|null, // Default: null
 *     cache?: scalar|Param|null, // Default: true
 *     charset?: scalar|Param|null, // Default: "%kernel.charset%"
 *     debug?: bool|Param, // Default: "%kernel.debug%"
 *     strict_variables?: bool|Param, // Default: "%kernel.debug%"
 *     auto_reload?: scalar|Param|null,
 *     optimizations?: int|Param,
 *     default_path?: scalar|Param|null, // The default path used to load templates. // Default: "%kernel.project_dir%/templates"
 *     file_name_pattern?: Param|string|list<scalar|Param|null>,
 *     paths?: array<string, mixed>,
 *     date?: array{ // The default format options used by the date filter.
 *         format?: scalar|Param|null, // Default: "F j, Y H:i"
 *         interval_format?: scalar|Param|null, // Default: "%d days"
 *         timezone?: scalar|Param|null, // The timezone used when formatting dates, when set to null, the timezone returned by date_default_timezone_get() is used. // Default: null
 *     },
 *     number_format?: array{ // The default format options for the number_format filter.
 *         decimals?: int|Param, // Default: 0
 *         decimal_point?: scalar|Param|null, // Default: "."
 *         thousands_separator?: scalar|Param|null, // Default: ","
 *     },
 *     mailer?: array{
 *         html_to_text_converter?: scalar|Param|null, // A service implementing the "Symfony\Component\Mime\HtmlToTextConverter\HtmlToTextConverterInterface". // Default: null
 *     },
 * }
 * @psalm-type WebProfilerConfig = array{
 *     toolbar?: bool|array{ // Profiler toolbar configuration
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         ajax_replace?: bool|Param, // Replace toolbar on AJAX requests // Default: false
 *     },
 *     intercept_redirects?: bool|Param, // Resolved at compile time // Default: false
 *     excluded_ajax_paths?: scalar|Param|null, // Default: "^/((index|app(_[\\w]+)?)\\.php/)?_wdt"
 * }
 * @psalm-type SymfonycastsTailwindConfig = array{
 *     input_css?: list<scalar|Param|null>,
 *     config_file?: scalar|Param|null, // Path to the tailwind.config.js file // Default: "%kernel.project_dir%/tailwind.config.js"
 *     binary?: scalar|Param|null, // The tailwind binary to use instead of downloading a new one // Default: null
 *     binary_version?: scalar|Param|null, // Tailwind CLI version to download - required unless "binary" is set (run "tailwind:init" to configure) // Default: null
 *     binary_platform?: "auto"|"linux-arm64"|"linux-arm64-musl"|"linux-x64"|"linux-x64-musl"|"macos-arm64"|"macos-x64"|"windows-x64"|Param, // Tailwind CLI platform to download - "auto" will try to detect the platform automatically // Default: "auto"
 *     postcss_config_file?: scalar|Param|null, // Path to PostCSS config file which is passed to the Tailwind CLI // Default: null
 *     strict_mode?: bool|Param|null, // When enabled, an exception will be thrown if there are no built assets (default: false in `test` env, true otherwise) // Default: null
 *     process_timeout?: int|Param, // Timeout in seconds for the Tailwind build process - use "0" to disable // Default: 60
 * }
 * @psalm-type StaticContentGeneratorConfig = array{
 *     output_directory?: scalar|Param|null, // Default: "%kernel.project_dir%/output"
 * }
 * @psalm-type StimulusConfig = array{
 *     controller_paths?: list<scalar|Param|null>,
 *     controllers_json?: scalar|Param|null, // Default: "%kernel.project_dir%/assets/controllers.json"
 * }
 * @psalm-type MonologConfig = array{
 *     use_microseconds?: scalar|Param|null, // Default: true
 *     timezone?: string|Param, // The timezone used for the timestamp of every log record (e.g. "UTC" or "Europe/Paris"). Defaults to the PHP default timezone. // Default: null
 *     channels?: list<scalar|Param|null>,
 *     handlers?: array<string, array{ // Default: []
 *         type?: scalar|Param|null,
 *         id?: scalar|Param|null,
 *         enabled?: bool|Param, // Default: true
 *         priority?: scalar|Param|null, // Default: 0
 *         level?: scalar|Param|null, // Default: "DEBUG"
 *         bubble?: bool|Param, // Default: true
 *         interactive_only?: bool|Param, // Default: false
 *         app_name?: scalar|Param|null, // Default: null
 *         include_stacktraces?: bool|Param, // Default: false
 *         base_path?: scalar|Param|null, // Default: null
 *         process_psr_3_messages?: array{
 *             enabled?: bool|Param|null, // Default: null
 *             date_format?: scalar|Param|null,
 *             remove_used_context_fields?: bool|Param,
 *             ...<string, mixed>
 *         },
 *         path?: scalar|Param|null, // Default: "%kernel.logs_dir%/%kernel.environment%.log"
 *         file_permission?: scalar|Param|null, // Default: null
 *         use_locking?: bool|Param, // Default: false
 *         filename_format?: scalar|Param|null, // Default: "{filename}-{date}"
 *         date_format?: scalar|Param|null, // Default: "Y-m-d"
 *         ident?: scalar|Param|null, // Default: "php"
 *         logopts?: scalar|Param|null, // Default: 1
 *         facility?: scalar|Param|null, // Default: "user"
 *         max_files?: scalar|Param|null, // Default: 0
 *         action_level?: scalar|Param|null, // Default: "WARNING"
 *         activation_strategy?: scalar|Param|null, // Default: null
 *         stop_buffering?: bool|Param, // Default: true
 *         passthru_level?: scalar|Param|null, // Default: null
 *         excluded_http_codes?: list<array{ // Default: []
 *             code?: scalar|Param|null,
 *             urls?: list<scalar|Param|null>,
 *         }>,
 *         accepted_levels?: list<scalar|Param|null>,
 *         min_level?: scalar|Param|null, // Default: "DEBUG"
 *         max_level?: scalar|Param|null, // Default: "EMERGENCY"
 *         buffer_size?: scalar|Param|null, // Default: 0
 *         flush_on_overflow?: bool|Param, // Default: false
 *         handler?: scalar|Param|null,
 *         url?: scalar|Param|null,
 *         exchange?: scalar|Param|null,
 *         exchange_name?: scalar|Param|null, // Default: "log"
 *         channel?: scalar|Param|null, // Default: null
 *         bot_name?: scalar|Param|null, // Default: "Monolog"
 *         use_attachment?: scalar|Param|null, // Default: true
 *         use_short_attachment?: scalar|Param|null, // Default: false
 *         include_extra?: scalar|Param|null, // Default: false
 *         icon_emoji?: scalar|Param|null, // Default: null
 *         webhook_url?: scalar|Param|null,
 *         exclude_fields?: list<scalar|Param|null>,
 *         token?: scalar|Param|null,
 *         region?: scalar|Param|null,
 *         source?: scalar|Param|null,
 *         use_ssl?: bool|Param, // Default: true
 *         user?: mixed,
 *         title?: scalar|Param|null, // Default: null
 *         host?: scalar|Param|null, // Default: null
 *         port?: scalar|Param|null, // Default: 514
 *         rfc?: scalar|Param|null, // Default: 1
 *         config?: list<scalar|Param|null>,
 *         members?: list<scalar|Param|null>,
 *         connection_string?: scalar|Param|null,
 *         timeout?: scalar|Param|null,
 *         time?: scalar|Param|null, // Default: 60
 *         deduplication_level?: scalar|Param|null, // Default: 400
 *         store?: scalar|Param|null, // Default: null
 *         connection_timeout?: scalar|Param|null,
 *         persistent?: bool|Param,
 *         message_type?: scalar|Param|null, // Default: 0
 *         expand_newlines?: bool|Param, // Default: false
 *         parse_mode?: scalar|Param|null, // Default: null
 *         disable_webpage_preview?: bool|Param|null, // Default: null
 *         disable_notification?: bool|Param|null, // Default: null
 *         split_long_messages?: bool|Param, // Default: false
 *         delay_between_messages?: bool|Param, // Default: false
 *         topic?: int|Param, // Default: null
 *         factor?: int|Param, // Default: 1
 *         tags?: Param|string|list<scalar|Param|null>,
 *         console_formatter_options?: mixed, // Default: []
 *         formatter?: scalar|Param|null,
 *         nested?: bool|Param, // Default: false
 *         publisher?: Param|string|array{
 *             id?: scalar|Param|null,
 *             hostname?: scalar|Param|null,
 *             port?: scalar|Param|null, // Default: 12201
 *             chunk_size?: scalar|Param|null, // Default: 1420
 *             encoder?: "json"|"compressed_json"|Param,
 *         },
 *         mongodb?: Param|string|array{
 *             id?: scalar|Param|null, // ID of a MongoDB\Client service
 *             uri?: scalar|Param|null,
 *             username?: scalar|Param|null,
 *             password?: scalar|Param|null,
 *             database?: scalar|Param|null, // Default: "monolog"
 *             collection?: scalar|Param|null, // Default: "logs"
 *         },
 *         elasticsearch?: Param|string|array{
 *             id?: scalar|Param|null,
 *             hosts?: list<scalar|Param|null>,
 *             host?: scalar|Param|null,
 *             port?: scalar|Param|null, // Default: 9200
 *             transport?: scalar|Param|null, // Default: "Http"
 *             user?: scalar|Param|null, // Default: null
 *             password?: scalar|Param|null, // Default: null
 *         },
 *         index?: scalar|Param|null, // Default: "monolog"
 *         document_type?: scalar|Param|null, // Default: "logs"
 *         ignore_error?: scalar|Param|null, // Default: false
 *         redis?: Param|string|array{
 *             id?: scalar|Param|null,
 *             host?: scalar|Param|null,
 *             password?: scalar|Param|null, // Default: null
 *             port?: scalar|Param|null, // Default: 6379
 *             database?: scalar|Param|null, // Default: 0
 *             key_name?: scalar|Param|null, // Default: "monolog_redis"
 *         },
 *         predis?: Param|string|array{ // Deprecated: The "predis" option is deprecated and ignored, use the "redis" option to configure the Predis client.
 *             id?: scalar|Param|null,
 *             host?: scalar|Param|null,
 *         },
 *         from_email?: scalar|Param|null,
 *         to_email?: Param|string|list<scalar|Param|null>,
 *         subject?: scalar|Param|null,
 *         content_type?: scalar|Param|null, // Default: null
 *         headers?: list<scalar|Param|null>,
 *         parameters?: list<scalar|Param|null>,
 *         mailer?: scalar|Param|null, // Default: null
 *         email_prototype?: Param|string|array{
 *             id?: scalar|Param|null,
 *             method?: scalar|Param|null, // Default: null
 *         },
 *         verbosity_levels?: array{
 *             VERBOSITY_QUIET?: scalar|Param|null, // Default: "ERROR"
 *             VERBOSITY_NORMAL?: scalar|Param|null, // Default: "WARNING"
 *             VERBOSITY_VERBOSE?: scalar|Param|null, // Default: "NOTICE"
 *             VERBOSITY_VERY_VERBOSE?: scalar|Param|null, // Default: "INFO"
 *             VERBOSITY_DEBUG?: scalar|Param|null, // Default: "DEBUG"
 *         },
 *         channels?: Param|string|array{
 *             type?: scalar|Param|null,
 *             elements?: list<scalar|Param|null>,
 *             ...<string, mixed>
 *         },
 *     }>,
 * }
 * @psalm-type TwigExtraConfig = array{
 *     cache?: bool|array{
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *     },
 *     html?: bool|array{
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *     },
 *     markdown?: bool|array{
 *         enabled?: bool|Param, // Resolved at compile time // Default: true
 *     },
 *     intl?: bool|array{
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *     },
 *     cssinliner?: bool|array{
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *     },
 *     inky?: bool|array{
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *     },
 *     string?: bool|array{
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *     },
 *     commonmark?: array{
 *         renderer?: array{ // Array of options for rendering HTML.
 *             block_separator?: scalar|Param|null,
 *             inner_separator?: scalar|Param|null,
 *             soft_break?: scalar|Param|null,
 *         },
 *         html_input?: "strip"|"allow"|"escape"|Param, // How to handle HTML input.
 *         allow_unsafe_links?: bool|Param, // Remove risky link and image URLs by setting this to false. // Default: true
 *         max_nesting_level?: int|Param, // The maximum nesting level for blocks. // Default: 9223372036854775807
 *         max_delimiters_per_line?: int|Param, // The maximum number of strong/emphasis delimiters per line. // Default: 9223372036854775807
 *         slug_normalizer?: array{ // Array of options for configuring how URL-safe slugs are created.
 *             instance?: mixed,
 *             max_length?: int|Param, // Default: 255
 *             unique?: mixed,
 *         },
 *         commonmark?: array{ // Array of options for configuring the CommonMark core extension.
 *             enable_em?: bool|Param, // Default: true
 *             enable_strong?: bool|Param, // Default: true
 *             use_asterisk?: bool|Param, // Default: true
 *             use_underscore?: bool|Param, // Default: true
 *             unordered_list_markers?: list<scalar|Param|null>,
 *         },
 *         ...<string, mixed>
 *     },
 * }
 * @psalm-type PrestaSitemapConfig = array{
 *     generator?: scalar|Param|null, // Default: "presta_sitemap.generator_default"
 *     dumper?: scalar|Param|null, // Default: "presta_sitemap.dumper_default"
 *     timetolive?: int|Param, // Default: 3600
 *     sitemap_file_prefix?: scalar|Param|null, // Sets sitemap filename prefix defaults to "sitemap" -> sitemap.xml (for index); sitemap.<section>.xml(.gz) (for sitemaps) // Default: "sitemap"
 *     items_by_set?: int|Param, // The maximum number of items allowed in single sitemap. // Default: 50000
 *     route_annotation_listener?: scalar|Param|null, // Default: true
 *     dump_directory?: scalar|Param|null, // The directory to which the sitemap will be dumped. It can be either absolute, or relative (to the place where the command will be triggered). Default to Symfony's public dir. // Default: "%kernel.project_dir%/public"
 *     defaults?: array{
 *         priority?: scalar|Param|null, // Default: 0.5
 *         changefreq?: scalar|Param|null, // Default: "daily"
 *         lastmod?: scalar|Param|null, // Default: "now"
 *     },
 *     default_section?: scalar|Param|null, // The default section in which static routes are registered. // Default: "default"
 *     alternate?: bool|array{ // Automatically generate alternate (hreflang) urls with static routes. Requires route_annotation_listener config to be enabled.
 *         enabled?: bool|Param, // Resolved at compile time // Default: false
 *         default_locale?: scalar|Param|null, // The default locale of your routes. // Default: "en"
 *         locales?: Param|string|list<scalar|Param|null>,
 *         i18n?: "symfony"|"jms"|Param, // Strategy used to create your i18n routes. // Default: "symfony"
 *     },
 * }
 * @psalm-type FlowTelemetryConfig = array{
 *     enabled?: bool|Param, // Enable the bundle. When false no flow.telemetry.* service is registered (default: true) // Default: true
 *     resource?: array{ // OpenTelemetry Resource configuration with automatic detection (https://opentelemetry.io/docs/specs/semconv/resource/)
 *         detectors?: array{ // Resource detector configuration for automatic attribute detection
 *             enabled?: bool|Param, // Enable resource detectors (default: true) // Default: true
 *             static?: array{ // Static detectors - values that do not change while a process runs
 *                 cache?: array{ // File cache for the two detections that cost something. os and host are stored in sys_get_temp_dir()/flow_telemetry_resource_host.cache: they are the same for every application on a host. git is stored in %kernel.cache_dir%/flow_telemetry_resource_git.cache, which a release replaces. Every other attribute is read in every process.
 *                     enabled?: bool|Param, // Cache the os, host and git resource attributes // Default: true
 *                 },
 *                 os?: array{ // OS detector - detects os.type, os.name, os.version, os.description
 *                     enabled?: bool|Param, // Default: true
 *                 },
 *                 host?: array{ // Host detector - detects host.name, host.arch, host.id
 *                     enabled?: bool|Param, // Default: true
 *                 },
 *                 service?: array{ // Service detector - detects service.name and service.version from composer.json
 *                     enabled?: bool|Param, // Default: true
 *                 },
 *                 deployment?: array{ // Deployment detector - detects deployment.environment.name from Symfony kernel environment
 *                     enabled?: bool|Param, // Default: true
 *                 },
 *                 git?: array{ // Git detector - detects vcs.ref.head.* and vcs.repository.url.full by invoking the git binary. Disabled by default; the remote URL is reported with any embedded credentials stripped.
 *                     enabled?: bool|Param, // Enable the git detector (default: false) // Default: false
 *                     binary?: scalar|Param|null, // Path to the git binary (default: "git", resolved from $PATH) // Default: "git"
 *                     working_directory?: scalar|Param|null, // Directory to run git in (default: %kernel.project_dir%) // Default: null
 *                 },
 *                 environment?: array{ // Environment detector - reads OTEL_SERVICE_NAME and OTEL_RESOURCE_ATTRIBUTES
 *                     enabled?: bool|Param, // Default: true
 *                 },
 *             },
 *             dynamic?: array{ // Dynamic detectors - values that may change between requests/commands (never cached)
 *                 process?: array{ // Process detector - detects process.pid, process.runtime.*, process.executable.*
 *                     enabled?: bool|Param, // Default: true
 *                 },
 *             },
 *         },
 *         custom?: array<string, mixed>,
 *     },
 *     clock_service_id?: scalar|Param|null, // Custom PSR-20 clock service ID. If not provided, uses built-in SystemClock. // Default: null
 *     framework_logger?: scalar|Param|null, // Name of the logger (matching a key under "loggers", or "default") whose PSR-3 wrapper will be aliased to Symfony's "logger" service. Leave null to auto-replace only when Symfony's default HttpKernel Logger is currently bound. // Default: null
 *     capture_framework_channels?: bool|Param, // Reroute services Symfony tags "monolog.logger" to per-channel Flow telemetry loggers. Disabled by default to avoid colliding with MonologBundle, which claims the same tag. // Default: false
 *     channel_attribute_target?: "scope"|"signal"|"both"|Param, // Where the "flow.log.channel" attribute of a synthesized channel logger is placed: "scope" (instrumentation scope), "signal" (every emitted record), or "both" (default). Applies to framework-captured and #[WithTelemetryChannel] channels alike. // Default: "both"
 *     context_storage?: array{ // Context storage configuration
 *         type?: "memory"|"service"|Param, // Default: "memory"
 *         service_id?: scalar|Param|null, // Custom context storage service ID (only for type: service) // Default: null
 *     },
 *     propagator?: array{ // Context propagator configuration for distributed tracing
 *         type?: "w3c"|"tracecontext"|"baggage"|"service"|Param, // Propagator type: 'w3c' (W3C TraceContext + Baggage), 'tracecontext' (W3C TraceContext only), 'baggage' (W3C Baggage only), 'service' (custom) // Default: "w3c"
 *         service_id?: scalar|Param|null, // Custom propagator service ID (only for type: service) // Default: null
 *     },
 *     error_handlers?: array<string, array{ // Default: []
 *         type?: "error_log"|"stream"|"syslog"|"udp_syslog"|"composite"|"noop"|"service"|Param, // Default: "error_log"
 *         message_type?: "operating_system"|"email"|"file"|"sapi"|Param, // error_log message type (only for type: error_log) // Default: "operating_system"
 *         expand_newlines?: bool|Param, // Emit one error_log() call per line (only for type: error_log) // Default: false
 *         message_prefix?: scalar|Param|null, // Prefix prepended to each formatted Throwable (error_log + stream) // Default: "[flow-telemetry]"
 *         destination?: scalar|Param|null, // File path or php:// stream URI (required for type: stream) // Default: null
 *         file_permissions?: int|Param, // Permissions applied when creating new files (only for type: stream) // Default: 420
 *         create_directories?: bool|Param, // Create parent directories of the destination if they do not exist (only for type: stream) // Default: true
 *         ident?: scalar|Param|null, // Syslog identity tag (syslog + udp_syslog) // Default: "flow-telemetry"
 *         facility?: "auth"|"cron"|"daemon"|"kernel"|"local0"|"local1"|"local2"|"local3"|"local4"|"local5"|"local6"|"local7"|"lpr"|"mail"|"news"|"syslog"|"user"|"uucp"|Param, // Syslog facility (syslog + udp_syslog) // Default: "user"
 *         log_opts?: int|Param, // Bitmask of LOG_* options passed to openlog() (only for type: syslog) // Default: 1
 *         severity?: "alert"|"critical"|"debug"|"emergency"|"error"|"info"|"notice"|"warning"|Param, // Syslog severity (syslog + udp_syslog) // Default: "error"
 *         host?: scalar|Param|null, // Remote syslog host (required for type: udp_syslog) // Default: null
 *         port?: int|Param, // Remote syslog port (only for type: udp_syslog) // Default: 514
 *         handlers?: list<scalar|Param|null>,
 *         service_id?: scalar|Param|null, // Custom error handler service ID (only for type: service) // Default: null
 *     }>,
 *     exporters?: array<string, array{ // Default: []
 *         enabled?: bool|Param, // When false, this exporter is replaced by a no-op (void) exporter: nothing is exported to its backend, while profiler capture and every other exporter keep working. Set it per environment to keep telemetry in the profiler without shipping it to a collector. Defaults to true. // Default: true
 *         otlp?: array{ // OTLP exporter — embeds its transport configuration inline
 *             error_handler?: scalar|Param|null, // Name of an error_handler entry forwarded to the OTLP exporter // Default: "default"
 *             transport?: array{ // Transport configuration (required when exporter type is "otlp")
 *                 type?: "curl"|"async_curl"|"grpc"|"stream"|"service"|Param, // Transport type: 'curl' (synchronous), 'async_curl' (curl_multi, requires pumping), 'grpc', 'stream', 'service' // Default: "curl"
 *                 endpoint?: scalar|Param|null, // OTLP endpoint URL for curl/grpc, or destination file path / php:// stream wrapper URI for stream (required unless type: service) // Default: null
 *                 file_permissions?: int|Param, // Permissions applied when creating new files (stream only; ignored for php:// destinations) // Default: 420
 *                 create_directories?: bool|Param, // Create parent directories of the destination path if they do not exist (stream only; ignored for php:// destinations) // Default: true
 *                 timeout_ms?: int|Param, // Per-request deadline in milliseconds (curl: total request, default 10000ms; async_curl: default 5000ms; grpc: default 250ms).
 *                 headers?: array<string, scalar|Param|null>,
 *                 connect_timeout_ms?: int|Param, // Connection-establishment deadline in milliseconds (curl/async_curl only; curl default 250ms, async_curl default 1500ms).
 *                 pump_timeout_ms?: int|Param, // Per-tick() bounded pump budget in milliseconds (async_curl only). 0 = single non-blocking exec round. Default 100ms.
 *                 shutdown_timeout_ms?: int|Param, // Wall-clock budget in milliseconds for draining pending requests at shutdown (curl/grpc). Default 5000ms.
 *                 compression?: bool|Param, // Enable automatic response decompression (curl only) // Default: false
 *                 follow_redirects?: bool|Param, // Follow HTTP redirects (curl only) // Default: true
 *                 max_redirects?: int|Param, // Maximum number of redirects to follow (curl only) // Default: 3
 *                 proxy?: scalar|Param|null, // Proxy server URL (curl only) // Default: null
 *                 ssl_verify_peer?: bool|Param, // Verify SSL peer certificate (curl only) // Default: true
 *                 ssl_verify_host?: bool|Param, // Verify SSL host name (curl only) // Default: true
 *                 ssl_cert_path?: scalar|Param|null, // Path to SSL client certificate (curl only) // Default: null
 *                 ssl_key_path?: scalar|Param|null, // Path to SSL client private key (curl only) // Default: null
 *                 ca_info_path?: scalar|Param|null, // Path to CA certificate bundle (curl only) // Default: null
 *                 insecure?: bool|Param, // Allow insecure connections (grpc only) // Default: true
 *                 service_id?: scalar|Param|null, // Custom transport service ID (only for type: service) // Default: null
 *                 encoding?: "json"|"protobuf"|Param, // OTLP wire encoding (curl only); JSON or Protobuf as defined by the OTLP/HTTP spec // Default: "json"
 *                 failover?: array{ // Optional failover transport receiving prior batches when the primary transport fails (curl/grpc primaries only).
 *                     type?: "curl"|"async_curl"|"grpc"|"stream"|"service"|Param, // Transport type: 'curl' (synchronous), 'async_curl' (curl_multi, requires pumping), 'grpc', 'stream', 'service' // Default: "curl"
 *                     endpoint?: scalar|Param|null, // OTLP endpoint URL for curl/grpc, or destination file path / php:// stream wrapper URI for stream (required unless type: service) // Default: null
 *                     file_permissions?: int|Param, // Permissions applied when creating new files (stream only; ignored for php:// destinations) // Default: 420
 *                     create_directories?: bool|Param, // Create parent directories of the destination path if they do not exist (stream only; ignored for php:// destinations) // Default: true
 *                     timeout_ms?: int|Param, // Per-request deadline in milliseconds (curl: total request, default 10000ms; async_curl: default 5000ms; grpc: default 250ms).
 *                     headers?: array<string, scalar|Param|null>,
 *                     connect_timeout_ms?: int|Param, // Connection-establishment deadline in milliseconds (curl/async_curl only; curl default 250ms, async_curl default 1500ms).
 *                     pump_timeout_ms?: int|Param, // Per-tick() bounded pump budget in milliseconds (async_curl only). 0 = single non-blocking exec round. Default 100ms.
 *                     shutdown_timeout_ms?: int|Param, // Wall-clock budget in milliseconds for draining pending requests at shutdown (curl/grpc). Default 5000ms.
 *                     compression?: bool|Param, // Enable automatic response decompression (curl only) // Default: false
 *                     follow_redirects?: bool|Param, // Follow HTTP redirects (curl only) // Default: true
 *                     max_redirects?: int|Param, // Maximum number of redirects to follow (curl only) // Default: 3
 *                     proxy?: scalar|Param|null, // Proxy server URL (curl only) // Default: null
 *                     ssl_verify_peer?: bool|Param, // Verify SSL peer certificate (curl only) // Default: true
 *                     ssl_verify_host?: bool|Param, // Verify SSL host name (curl only) // Default: true
 *                     ssl_cert_path?: scalar|Param|null, // Path to SSL client certificate (curl only) // Default: null
 *                     ssl_key_path?: scalar|Param|null, // Path to SSL client private key (curl only) // Default: null
 *                     ca_info_path?: scalar|Param|null, // Path to CA certificate bundle (curl only) // Default: null
 *                     insecure?: bool|Param, // Allow insecure connections (grpc only) // Default: true
 *                     service_id?: scalar|Param|null, // Custom transport service ID (only for type: service) // Default: null
 *                     encoding?: "json"|"protobuf"|Param, // OTLP wire encoding (curl only); JSON or Protobuf as defined by the OTLP/HTTP spec // Default: "json"
 *                     ...<string, mixed>
 *                 },
 *                 ...<string, mixed>
 *             },
 *         },
 *         service?: array{ // Aliases an existing Symfony service implementing Flow\Telemetry\Exporter\Exporter
 *             id?: scalar|Param|null, // Service id of the user-provided exporter (required)
 *         },
 *         console?: array<mixed>,
 *         memory?: array<mixed>,
 *         void?: array<mixed>,
 *     }>,
 *     tracer_provider?: array{ // TracerProvider configuration. Defaults to void if omitted.
 *         error_handler?: scalar|Param|null, // Name of an error_handler entry forwarded to the TracerProvider // Default: "default"
 *         sampler?: array{ // Trace sampler configuration
 *             type?: "always_on"|"always_off"|"trace_id_ratio"|"parent_based"|"attribute_matching"|"service"|Param, // Default: "parent_based"
 *             ratio?: float|Param, // Sampling ratio for trace_id_ratio type (0.0 to 1.0) // Default: 1.0
 *             service_id?: scalar|Param|null, // Custom sampler service ID (only for type: service) // Default: null
 *             exclude?: bool|Param, // attribute_matching: when true (default) a match drops the span; when false only matching spans are sampled // Default: true
 *             sources?: list<"signal"|"resource"|"scope"|Param>,
 *             cache_dir?: scalar|Param|null, // attribute_matching: directory for the generated matcher cache. Defaults to %kernel.cache_dir%/flow_telemetry_filters // Default: null
 *             cache_dir_permissions?: int|Param, // attribute_matching: octal mode applied when the matcher cache directory is created (default 0o700, owner-only; write it as a YAML octal literal e.g. 0o750) // Default: 448
 *             matcher?: mixed, // attribute_matching: the matcher tree (all/any/not or a leaf rule { path, mode, value, case_sensitive? }); nestable to any depth // Default: null
 *             root?: array{ // parent_based: sampler used for root spans that have no parent (default: always_on). Set to always_off to trace only requests that arrive with a sampled traceparent.
 *                 type?: "always_on"|"always_off"|"trace_id_ratio"|Param, // Default: "always_on"
 *                 ratio?: float|Param, // Default: 1.0
 *             },
 *             delegate?: array{ // attribute_matching: sampler that decides spans which do not match (default: always_on)
 *                 type?: "always_on"|"always_off"|"trace_id_ratio"|Param, // Default: "always_on"
 *                 ratio?: float|Param, // Default: 1.0
 *             },
 *         },
 *         processor?: array{ // Span processor configuration
 *             type?: "composite"|"memory"|"batching"|"passthrough"|"void"|"service"|"attribute_filtering"|Param, // Default: "void"
 *             batch_size?: int|Param, // Batch size for batching processor // Default: 512
 *             max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *             exporter?: scalar|Param|null, // Name of a top-level exporter referenced by this processor // Default: null
 *             service_id?: scalar|Param|null, // Custom processor service ID (only for type: service) // Default: null
 *             minimum_severity?: "trace"|"debug"|"info"|"warn"|"error"|"fatal"|Param, // Minimum severity level for severity_filtering processor (only for log processors) // Default: "info"
 *             error_handler?: scalar|Param|null, // Name of an error_handler entry forwarded to this processor // Default: "default"
 *             exclude?: bool|Param, // attribute_filtering: when true (default) a match drops the signal; when false only matching signals are kept // Default: true
 *             sources?: list<"signal"|"resource"|"scope"|Param>,
 *             cache_dir?: scalar|Param|null, // attribute_filtering: directory for the generated matcher cache. Defaults to %kernel.cache_dir%/flow_telemetry_filters // Default: null
 *             cache_dir_permissions?: int|Param, // attribute_filtering: octal mode applied when the matcher cache directory is created (default 0o700, owner-only; write it as a YAML octal literal e.g. 0o750) // Default: 448
 *             matcher?: mixed, // attribute_filtering: the matcher tree. A node is exactly one of: "all"/"any" (a list of child matchers), "not" (a single child matcher), or a leaf rule { path, mode, value, case_sensitive? }. Nestable to any depth. // Default: null
 *             processors?: list<array{ // Default: []
 *                 type?: "memory"|"batching"|"passthrough"|"void"|"service"|"attribute_filtering"|Param,
 *                 batch_size?: int|Param, // Default: 512
 *                 max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *                 exporter?: scalar|Param|null, // Default: null
 *                 service_id?: scalar|Param|null, // Default: null
 *                 minimum_severity?: "trace"|"debug"|"info"|"warn"|"error"|"fatal"|Param, // Default: "info"
 *                 error_handler?: scalar|Param|null, // Name of an error_handler entry forwarded to this child processor // Default: "default"
 *                 exclude?: bool|Param, // Default: true
 *                 sources?: list<"signal"|"resource"|"scope"|Param>,
 *                 cache_dir?: scalar|Param|null, // Default: null
 *                 cache_dir_permissions?: int|Param, // Default: 448
 *                 matcher?: mixed, // Default: null
 *                 inner_processor?: array{ // Inner (wrapped) processor for severity_filtering / attribute_filtering
 *                     type?: "memory"|"batching"|"passthrough"|"void"|"service"|Param,
 *                     batch_size?: int|Param, // Batch size for batching processor // Default: 512
 *                     max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *                     exporter?: scalar|Param|null, // Name of a top-level exporter referenced by this processor // Default: null
 *                     service_id?: scalar|Param|null, // Custom processor service ID (only for type: service) // Default: null
 *                     error_handler?: scalar|Param|null, // Name of an error_handler entry forwarded to the inner processor // Default: "default"
 *                 },
 *             }>,
 *             inner_processor?: array{ // Inner (wrapped) processor for severity_filtering / attribute_filtering
 *                 type?: "memory"|"batching"|"passthrough"|"void"|"service"|Param,
 *                 batch_size?: int|Param, // Batch size for batching processor // Default: 512
 *                 max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *                 exporter?: scalar|Param|null, // Name of a top-level exporter referenced by this processor // Default: null
 *                 service_id?: scalar|Param|null, // Custom processor service ID (only for type: service) // Default: null
 *                 error_handler?: scalar|Param|null, // Name of an error_handler entry forwarded to the inner processor // Default: "default"
 *             },
 *             middleware?: list<array{ // Default: []
 *                 type?: "enriching"|"attribute_filtering"|"severity_filtering"|Param,
 *                 attributes?: array<string, mixed>,
 *                 minimum_severity?: "trace"|"debug"|"info"|"warn"|"error"|"fatal"|Param, // severity_filtering: minimum severity level // Default: "info"
 *                 exclude?: bool|Param, // attribute_filtering: when true (default) a match drops the entry; when false only matching entries are kept // Default: true
 *                 sources?: list<"signal"|"resource"|"scope"|Param>,
 *                 cache_dir?: scalar|Param|null, // attribute_filtering: directory for the generated matcher cache. Defaults to %kernel.cache_dir%/flow_telemetry_filters // Default: null
 *                 cache_dir_permissions?: int|Param, // attribute_filtering: octal mode applied when the matcher cache directory is created (default 0o700, owner-only; write it as a YAML octal literal e.g. 0o750) // Default: 448
 *                 matcher?: mixed, // attribute_filtering: the matcher tree (all/any/not or a leaf rule { path, mode, value, case_sensitive? }); nestable to any depth // Default: null
 *             }>,
 *             sink?: array{ // Terminal processor for the pipeline (only for type: pipeline)
 *                 type?: "composite"|"memory"|"batching"|"passthrough"|"void"|"service"|Param,
 *                 batch_size?: int|Param, // Default: 512
 *                 max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *                 exporter?: scalar|Param|null, // Default: null
 *                 service_id?: scalar|Param|null, // Default: null
 *                 error_handler?: scalar|Param|null, // Default: "default"
 *                 processors?: list<array{ // Default: []
 *                     type?: "memory"|"batching"|"passthrough"|"void"|"service"|Param,
 *                     batch_size?: int|Param, // Default: 512
 *                     max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *                     exporter?: scalar|Param|null, // Default: null
 *                     service_id?: scalar|Param|null, // Default: null
 *                     error_handler?: scalar|Param|null, // Default: "default"
 *                 }>,
 *             },
 *         },
 *     },
 *     meter_provider?: array{ // MeterProvider configuration. Defaults to void if omitted.
 *         error_handler?: scalar|Param|null, // Name of an error_handler entry forwarded to the MeterProvider // Default: "default"
 *         temporality?: "cumulative"|"delta"|Param, // Aggregation temporality // Default: "cumulative"
 *         processor?: array{ // Metric processor configuration
 *             type?: "composite"|"memory"|"batching"|"passthrough"|"void"|"service"|"attribute_filtering"|Param, // Default: "void"
 *             batch_size?: int|Param, // Batch size for batching processor // Default: 512
 *             max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *             exporter?: scalar|Param|null, // Name of a top-level exporter referenced by this processor // Default: null
 *             service_id?: scalar|Param|null, // Custom processor service ID (only for type: service) // Default: null
 *             minimum_severity?: "trace"|"debug"|"info"|"warn"|"error"|"fatal"|Param, // Minimum severity level for severity_filtering processor (only for log processors) // Default: "info"
 *             error_handler?: scalar|Param|null, // Name of an error_handler entry forwarded to this processor // Default: "default"
 *             exclude?: bool|Param, // attribute_filtering: when true (default) a match drops the signal; when false only matching signals are kept // Default: true
 *             sources?: list<"signal"|"resource"|"scope"|Param>,
 *             cache_dir?: scalar|Param|null, // attribute_filtering: directory for the generated matcher cache. Defaults to %kernel.cache_dir%/flow_telemetry_filters // Default: null
 *             cache_dir_permissions?: int|Param, // attribute_filtering: octal mode applied when the matcher cache directory is created (default 0o700, owner-only; write it as a YAML octal literal e.g. 0o750) // Default: 448
 *             matcher?: mixed, // attribute_filtering: the matcher tree. A node is exactly one of: "all"/"any" (a list of child matchers), "not" (a single child matcher), or a leaf rule { path, mode, value, case_sensitive? }. Nestable to any depth. // Default: null
 *             processors?: list<array{ // Default: []
 *                 type?: "memory"|"batching"|"passthrough"|"void"|"service"|"attribute_filtering"|Param,
 *                 batch_size?: int|Param, // Default: 512
 *                 max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *                 exporter?: scalar|Param|null, // Default: null
 *                 service_id?: scalar|Param|null, // Default: null
 *                 minimum_severity?: "trace"|"debug"|"info"|"warn"|"error"|"fatal"|Param, // Default: "info"
 *                 error_handler?: scalar|Param|null, // Name of an error_handler entry forwarded to this child processor // Default: "default"
 *                 exclude?: bool|Param, // Default: true
 *                 sources?: list<"signal"|"resource"|"scope"|Param>,
 *                 cache_dir?: scalar|Param|null, // Default: null
 *                 cache_dir_permissions?: int|Param, // Default: 448
 *                 matcher?: mixed, // Default: null
 *                 inner_processor?: array{ // Inner (wrapped) processor for severity_filtering / attribute_filtering
 *                     type?: "memory"|"batching"|"passthrough"|"void"|"service"|Param,
 *                     batch_size?: int|Param, // Batch size for batching processor // Default: 512
 *                     max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *                     exporter?: scalar|Param|null, // Name of a top-level exporter referenced by this processor // Default: null
 *                     service_id?: scalar|Param|null, // Custom processor service ID (only for type: service) // Default: null
 *                     error_handler?: scalar|Param|null, // Name of an error_handler entry forwarded to the inner processor // Default: "default"
 *                 },
 *             }>,
 *             inner_processor?: array{ // Inner (wrapped) processor for severity_filtering / attribute_filtering
 *                 type?: "memory"|"batching"|"passthrough"|"void"|"service"|Param,
 *                 batch_size?: int|Param, // Batch size for batching processor // Default: 512
 *                 max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *                 exporter?: scalar|Param|null, // Name of a top-level exporter referenced by this processor // Default: null
 *                 service_id?: scalar|Param|null, // Custom processor service ID (only for type: service) // Default: null
 *                 error_handler?: scalar|Param|null, // Name of an error_handler entry forwarded to the inner processor // Default: "default"
 *             },
 *             middleware?: list<array{ // Default: []
 *                 type?: "enriching"|"attribute_filtering"|"severity_filtering"|Param,
 *                 attributes?: array<string, mixed>,
 *                 minimum_severity?: "trace"|"debug"|"info"|"warn"|"error"|"fatal"|Param, // severity_filtering: minimum severity level // Default: "info"
 *                 exclude?: bool|Param, // attribute_filtering: when true (default) a match drops the entry; when false only matching entries are kept // Default: true
 *                 sources?: list<"signal"|"resource"|"scope"|Param>,
 *                 cache_dir?: scalar|Param|null, // attribute_filtering: directory for the generated matcher cache. Defaults to %kernel.cache_dir%/flow_telemetry_filters // Default: null
 *                 cache_dir_permissions?: int|Param, // attribute_filtering: octal mode applied when the matcher cache directory is created (default 0o700, owner-only; write it as a YAML octal literal e.g. 0o750) // Default: 448
 *                 matcher?: mixed, // attribute_filtering: the matcher tree (all/any/not or a leaf rule { path, mode, value, case_sensitive? }); nestable to any depth // Default: null
 *             }>,
 *             sink?: array{ // Terminal processor for the pipeline (only for type: pipeline)
 *                 type?: "composite"|"memory"|"batching"|"passthrough"|"void"|"service"|Param,
 *                 batch_size?: int|Param, // Default: 512
 *                 max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *                 exporter?: scalar|Param|null, // Default: null
 *                 service_id?: scalar|Param|null, // Default: null
 *                 error_handler?: scalar|Param|null, // Default: "default"
 *                 processors?: list<array{ // Default: []
 *                     type?: "memory"|"batching"|"passthrough"|"void"|"service"|Param,
 *                     batch_size?: int|Param, // Default: 512
 *                     max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *                     exporter?: scalar|Param|null, // Default: null
 *                     service_id?: scalar|Param|null, // Default: null
 *                     error_handler?: scalar|Param|null, // Default: "default"
 *                 }>,
 *             },
 *         },
 *     },
 *     logger_provider?: array{ // LoggerProvider configuration. Defaults to void if omitted.
 *         error_handler?: scalar|Param|null, // Name of an error_handler entry forwarded to the LoggerProvider // Default: "default"
 *         console_output?: bool|array{ // Tee emitted log records to the running console command output, filtered by CLI verbosity (-v/-vv/-vvv). The Flow equivalent of Symfony's Monolog ConsoleHandler; display only, exporters are unaffected. Off by default.
 *             enabled?: bool|Param, // Resolved at compile time // Default: false
 *             verbosity_levels?: array<string, "TRACE"|"DEBUG"|"INFO"|"WARN"|"ERROR"|"FATAL"|Param>,
 *         },
 *         processor?: array{ // Log processor configuration
 *             type?: "composite"|"memory"|"batching"|"passthrough"|"void"|"service"|"pipeline"|Param, // Default: "void"
 *             batch_size?: int|Param, // Batch size for batching processor // Default: 512
 *             max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *             exporter?: scalar|Param|null, // Name of a top-level exporter referenced by this processor // Default: null
 *             service_id?: scalar|Param|null, // Custom processor service ID (only for type: service) // Default: null
 *             minimum_severity?: "trace"|"debug"|"info"|"warn"|"error"|"fatal"|Param, // Minimum severity level for severity_filtering processor (only for log processors) // Default: "info"
 *             error_handler?: scalar|Param|null, // Name of an error_handler entry forwarded to this processor // Default: "default"
 *             exclude?: bool|Param, // attribute_filtering: when true (default) a match drops the signal; when false only matching signals are kept // Default: true
 *             sources?: list<"signal"|"resource"|"scope"|Param>,
 *             cache_dir?: scalar|Param|null, // attribute_filtering: directory for the generated matcher cache. Defaults to %kernel.cache_dir%/flow_telemetry_filters // Default: null
 *             cache_dir_permissions?: int|Param, // attribute_filtering: octal mode applied when the matcher cache directory is created (default 0o700, owner-only; write it as a YAML octal literal e.g. 0o750) // Default: 448
 *             matcher?: mixed, // attribute_filtering: the matcher tree. A node is exactly one of: "all"/"any" (a list of child matchers), "not" (a single child matcher), or a leaf rule { path, mode, value, case_sensitive? }. Nestable to any depth. // Default: null
 *             processors?: list<array{ // Default: []
 *                 type?: "memory"|"batching"|"passthrough"|"void"|"service"|Param,
 *                 batch_size?: int|Param, // Default: 512
 *                 max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *                 exporter?: scalar|Param|null, // Default: null
 *                 service_id?: scalar|Param|null, // Default: null
 *                 minimum_severity?: "trace"|"debug"|"info"|"warn"|"error"|"fatal"|Param, // Default: "info"
 *                 error_handler?: scalar|Param|null, // Name of an error_handler entry forwarded to this child processor // Default: "default"
 *                 exclude?: bool|Param, // Default: true
 *                 sources?: list<"signal"|"resource"|"scope"|Param>,
 *                 cache_dir?: scalar|Param|null, // Default: null
 *                 cache_dir_permissions?: int|Param, // Default: 448
 *                 matcher?: mixed, // Default: null
 *                 inner_processor?: array{ // Inner (wrapped) processor for severity_filtering / attribute_filtering
 *                     type?: "memory"|"batching"|"passthrough"|"void"|"service"|Param,
 *                     batch_size?: int|Param, // Batch size for batching processor // Default: 512
 *                     max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *                     exporter?: scalar|Param|null, // Name of a top-level exporter referenced by this processor // Default: null
 *                     service_id?: scalar|Param|null, // Custom processor service ID (only for type: service) // Default: null
 *                     error_handler?: scalar|Param|null, // Name of an error_handler entry forwarded to the inner processor // Default: "default"
 *                 },
 *             }>,
 *             inner_processor?: array{ // Inner (wrapped) processor for severity_filtering / attribute_filtering
 *                 type?: "memory"|"batching"|"passthrough"|"void"|"service"|Param,
 *                 batch_size?: int|Param, // Batch size for batching processor // Default: 512
 *                 max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *                 exporter?: scalar|Param|null, // Name of a top-level exporter referenced by this processor // Default: null
 *                 service_id?: scalar|Param|null, // Custom processor service ID (only for type: service) // Default: null
 *                 error_handler?: scalar|Param|null, // Name of an error_handler entry forwarded to the inner processor // Default: "default"
 *             },
 *             middleware?: list<array{ // Default: []
 *                 type?: "enriching"|"attribute_filtering"|"severity_filtering"|Param,
 *                 attributes?: array<string, mixed>,
 *                 minimum_severity?: "trace"|"debug"|"info"|"warn"|"error"|"fatal"|Param, // severity_filtering: minimum severity level // Default: "info"
 *                 exclude?: bool|Param, // attribute_filtering: when true (default) a match drops the entry; when false only matching entries are kept // Default: true
 *                 sources?: list<"signal"|"resource"|"scope"|Param>,
 *                 cache_dir?: scalar|Param|null, // attribute_filtering: directory for the generated matcher cache. Defaults to %kernel.cache_dir%/flow_telemetry_filters // Default: null
 *                 cache_dir_permissions?: int|Param, // attribute_filtering: octal mode applied when the matcher cache directory is created (default 0o700, owner-only; write it as a YAML octal literal e.g. 0o750) // Default: 448
 *                 matcher?: mixed, // attribute_filtering: the matcher tree (all/any/not or a leaf rule { path, mode, value, case_sensitive? }); nestable to any depth // Default: null
 *             }>,
 *             sink?: array{ // Terminal processor for the pipeline (only for type: pipeline)
 *                 type?: "composite"|"memory"|"batching"|"passthrough"|"void"|"service"|Param,
 *                 batch_size?: int|Param, // Default: 512
 *                 max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *                 exporter?: scalar|Param|null, // Default: null
 *                 service_id?: scalar|Param|null, // Default: null
 *                 error_handler?: scalar|Param|null, // Default: "default"
 *                 processors?: list<array{ // Default: []
 *                     type?: "memory"|"batching"|"passthrough"|"void"|"service"|Param,
 *                     batch_size?: int|Param, // Default: 512
 *                     max_batch_age?: float|Param, // Max batch age in seconds for batching processor; export at least this often in long-running processes (null = disabled) // Default: null
 *                     exporter?: scalar|Param|null, // Default: null
 *                     service_id?: scalar|Param|null, // Default: null
 *                     error_handler?: scalar|Param|null, // Default: "default"
 *                 }>,
 *             },
 *         },
 *     },
 *     instrumentation?: array{ // Auto-instrumentation configuration
 *         sanitization?: array{ // Sanitization of sensitive data in instrumentation attributes (OpenTelemetry semconv "instrumentation general sanitization")
 *             url?: array{ // URL sanitization for url.full / url.query of http_kernel, http_client and psr18_client spans
 *                 sensitive_query_parameters?: list<scalar|Param|null>,
 *             },
 *         },
 *         http_kernel?: bool|array{ // HTTP kernel request tracing configuration
 *             enabled?: bool|Param, // Resolved at compile time // Default: false
 *             exclude_paths?: list<array{ // Default: []
 *                 path?: scalar|Param|null, // Path pattern (exact or regex with / delimiters)
 *                 method?: scalar|Param|null, // HTTP method (omit for all methods) // Default: null
 *             }>,
 *             context_propagation?: bool|Param, // Extract trace context from incoming request headers and inject it into outgoing response headers (requires flow-php/symfony-http-foundation-telemetry-bridge; silently disabled when absent) // Default: true
 *             context_propagation_query?: bool|Param, // Also extract trace context from the URL query string (for links / full-page navigations that cannot send headers); headers take precedence. Security: lets callers inject a traceparent, so keep off unless needed. Requires context_propagation. // Default: false
 *             require_trace_context?: bool|Param, // Only trace requests that arrive with a trace context (traceparent header, or query string when context_propagation_query is on). Requests without one are suppressed entirely, including their DBAL/cache spans. Scoped to HTTP only - console commands and messenger workers are unaffected. Requires context_propagation. // Default: false
 *             route_naming?: "path"|"name"|Param, // What routed request spans use for their name and the http.route attribute: "path" (route path template, e.g. /orders/{id}; OTEL semconv default) or "name" (Symfony route name). Sub-requests fall back to the controller; unrouted requests use the method only. // Default: "path"
 *             trace_controller?: bool|Param, // Trace controller body execution as a child of the request span (span name = resolved controller) // Default: true
 *             trace_controller_resolution?: bool|Param, // Trace controller resolution (controller.get_callable span); opt-in, finer detail // Default: false
 *             trace_controller_arguments?: bool|Param, // Trace argument resolution as a single aggregate span (controller.get_arguments); opt-in // Default: false
 *             trace_controller_argument_resolvers?: bool|Param, // Trace each argument value resolver individually (controller.argument_value_resolver span); opt-in, higher cardinality // Default: false
 *         },
 *         console?: bool|array{ // Console command tracing configuration
 *             enabled?: bool|Param, // Resolved at compile time // Default: false
 *             exclude_commands?: list<scalar|Param|null>,
 *         },
 *         messenger?: bool|array{ // Messenger tracing configuration
 *             enabled?: bool|Param, // Resolved at compile time // Default: false
 *             context_propagation?: bool|Param, // Enable context propagation across message boundaries (requires propagator) // Default: true
 *             trace?: bool|Param, // Emit a per-message span for each consumed/produced message. When false, the worker is fully suppressed and only metrics are emitted (if metrics are enabled). // Default: true
 *             metrics?: bool|Param, // Emit OTEL messaging metrics for consumed/sent messages (messaging.client.consumed.messages, messaging.client.sent.messages) and processing duration (messaging.process.duration) // Default: true
 *             span_naming?: "transport"|"message_name"|"message_fqcn"|Param, // What messenger spans use for the part of their name after the operation: "transport" (OTEL semconv destination, e.g. "process async"; unknown on dispatch, so producer spans are named after the operation alone; default), "message_name" (message short class name, e.g. "send CreateOrderMessage") or "message_fqcn" (fully qualified class name). The transport stays on the messaging.destination.name attribute regardless. // Default: "transport"
 *         },
 *         twig?: bool|array{ // Twig template tracing configuration
 *             enabled?: bool|Param, // Resolved at compile time // Default: false
 *             trace_templates?: bool|Param, // Trace template rendering // Default: true
 *             trace_blocks?: bool|Param, // Trace block rendering // Default: false
 *             trace_macros?: bool|Param, // Trace macro execution // Default: false
 *             exclude_templates?: list<scalar|Param|null>,
 *         },
 *         security?: bool|array{ // Decorate the request span with the authenticated user (requires symfony/security-core; login capture requires symfony/security-http)
 *             enabled?: bool|Param, // Resolved at compile time // Default: false
 *             fields?: array{
 *                 id?: array{ // User identifier (TokenInterface::getUserIdentifier())
 *                     enabled?: bool|Param, // Default: true
 *                     attribute?: scalar|Param|null, // Span attribute key // Default: "user.id"
 *                 },
 *                 roles?: array{ // Token role names (TokenInterface::getRoleNames())
 *                     enabled?: bool|Param, // Default: false
 *                     attribute?: scalar|Param|null, // Span attribute key // Default: "user.roles"
 *                 },
 *                 email?: array{ // User email, read from a getter on the user object
 *                     enabled?: bool|Param, // Default: false
 *                     attribute?: scalar|Param|null, // Span attribute key // Default: "user.email"
 *                     getter?: scalar|Param|null, // User method to read the email from // Default: "getEmail"
 *                 },
 *             },
 *         },
 *         http_client?: bool|array{ // HTTP client request tracing configuration
 *             enabled?: bool|Param, // Resolved at compile time // Default: false
 *             exclude_clients?: list<scalar|Param|null>,
 *         },
 *         psr18_client?: bool|array{ // PSR-18 HTTP client request tracing configuration
 *             enabled?: bool|Param, // Resolved at compile time // Default: false
 *             exclude_clients?: list<scalar|Param|null>,
 *         },
 *         dbal?: bool|array{ // Doctrine DBAL query tracing configuration
 *             enabled?: bool|Param, // Resolved at compile time // Default: false
 *             max_sql_length?: int|Param, // Maximum SQL length in span attributes (0 = no limit) // Default: 1000
 *             collect_metrics?: bool|Param, // Record the db.client.operation.duration histogram // Default: true
 *             include_parameters?: bool|Param, // Include bound statement parameters in span attributes (security consideration) // Default: false
 *             max_parameters?: int|Param, // Maximum number of parameters to include when include_parameters is enabled // Default: 10
 *             max_parameter_length?: int|Param, // Maximum length for each included parameter value // Default: 100
 *             transaction_spans?: "grouped"|"per_operation"|"off"|Param, // How transactions are traced: "grouped" (one BEGIN TRANSACTION span holding the queries), "per_operation" (a short span per BEGIN/COMMIT/ROLLBACK), or "off" (no transaction spans) // Default: "grouped"
 *             exclude_connections?: list<scalar|Param|null>,
 *             exclude_tables?: list<scalar|Param|null>,
 *         },
 *         cache?: bool|array{ // Symfony Cache tracing configuration
 *             enabled?: bool|Param, // Resolved at compile time // Default: false
 *             exclude_pools?: list<scalar|Param|null>,
 *             flush_deferred?: bool|Param, // Commit deferred cache writes on request/command termination and after each consumed message, inside one "cache.flush" span, so a Doctrine DBAL pool's deferred writes group under a single trace instead of orphaning at process shutdown // Default: false
 *         },
 *     },
 *     profiler?: array{ // Symfony Web Profiler integration (dev only; requires symfony/web-profiler-bundle)
 *         enabled?: mixed, // null (default) = auto-enable iff WebProfilerBundle is present; true/false to force on/off // Default: null
 *         capture_logs?: bool|Param, // Also tee logs into the profiler store (Symfony already has a Logs panel; off by default) // Default: false
 *     },
 *     tracers?: array<string, array{ // Default: []
 *         version?: scalar|Param|null, // Instrumentation scope version // Default: "unknown"
 *         schema_url?: scalar|Param|null, // Schema URL for semantic conventions // Default: null
 *         attributes?: array{ // Scope and signal attribute defaults for this instrumentation scope
 *             scope?: array<string, mixed>,
 *             signal?: array<string, mixed>,
 *         },
 *     }>,
 *     meters?: array<string, array{ // Default: []
 *         version?: scalar|Param|null, // Instrumentation scope version // Default: "unknown"
 *         schema_url?: scalar|Param|null, // Schema URL for semantic conventions // Default: null
 *         attributes?: array{ // Scope and signal attribute defaults for this instrumentation scope
 *             scope?: array<string, mixed>,
 *             signal?: array<string, mixed>,
 *         },
 *     }>,
 *     loggers?: array<string, array{ // Default: []
 *         version?: scalar|Param|null, // Instrumentation scope version // Default: "unknown"
 *         schema_url?: scalar|Param|null, // Schema URL for semantic conventions // Default: null
 *         attributes?: array{ // Scope and signal attribute defaults for this instrumentation scope
 *             scope?: array<string, mixed>,
 *             signal?: array<string, mixed>,
 *         },
 *     }>,
 * }
 * @psalm-type PlaywrightConfig = array{
 *     enabled?: bool|Param, // Enable Playwright Symfony integration // Default: true
 *     intercepted_hosts?: list<scalar|Param|null>,
 *     debug?: bool|Param, // Enable debug mode for Playwright integration // Default: "%kernel.debug%"
 *     node_path?: scalar|Param|null, // Path to the Node.js executable running the Playwright server (auto-detected when null, can be overridden per browser) // Default: null
 *     default_browser?: scalar|Param|null, // Name of the default Playwright browser to autowire // Default: "default"
 *     base_url?: scalar|Param|null, // Base URL used when Playwright builds absolute URLs during tests (defaults to the PLAYWRIGHT_BASE_URL env var when defined, http://localhost otherwise) // Default: "%env(default::PLAYWRIGHT_BASE_URL)%"
 *     debug_logging?: bool|Param, // Enable verbose Playwright logging without requiring environment variables // Default: false
 *     browsers?: array<string, array{ // Default: {"default":{"type":"chromium","headless":true,"timeout_ms":30000,"slowmo_ms":0,"args":[],"env":[]}}
 *         type?: "chromium"|"firefox"|"webkit"|Param, // Browser engine type // Default: "chromium"
 *         headless?: bool|Param, // Default: true
 *         timeout_ms?: int|Param, // Timeout in milliseconds for Playwright operations // Default: 30000
 *         slowmo_ms?: int|Param, // Slow down every operation by the given milliseconds // Default: 0
 *         args?: list<scalar|Param|null>,
 *         env?: array<string, scalar|Param|null>,
 *         node_path?: scalar|Param|null, // Override global node_path for this browser // Default: null
 *         min_node_version?: scalar|Param|null, // Minimum Node.js version required to launch the server // Default: "20.0.0"
 *         channel?: scalar|Param|null, // Browser distribution channel, e.g. chrome-beta or msedge // Default: null
 *         screenshot_dir?: scalar|Param|null, // Default directory where page screenshots are saved // Default: null
 *         downloads_dir?: scalar|Param|null, // Directory where downloads are stored // Default: null
 *         videos_dir?: scalar|Param|null, // Directory where context videos are recorded // Default: null
 *         tracing?: array{ // Record a Playwright trace for contexts created from this configuration
 *             enabled?: bool|Param, // Default: false
 *             dir?: scalar|Param|null, // Default: null
 *             screenshots?: bool|Param, // Default: false
 *             snapshots?: bool|Param, // Default: false
 *         },
 *         proxy?: array{ // Proxy applied to the browser
 *             server?: scalar|Param|null, // Proxy server, e.g. http://host:port
 *             username?: scalar|Param|null, // Default: null
 *             password?: scalar|Param|null, // Default: null
 *             bypass?: scalar|Param|null, // Comma-separated hosts to bypass // Default: null
 *         },
 *     }>,
 *     assets?: array{ // Asset handling configuration used by the in-process dev server bridge
 *         public_roots?: list<scalar|Param|null>,
 *         prefixes?: list<scalar|Param|null>,
 *         disable_cache?: bool|Param, // Disable HTTP caching of assets served via the bridge (useful for tests) // Default: true
 *     },
 * }
 * @psalm-type ConfigType = array{
 *     imports?: ImportsConfig,
 *     parameters?: ParametersConfig,
 *     services?: ServicesConfig,
 *     framework?: FrameworkConfig,
 *     twig?: TwigConfig,
 *     symfonycasts_tailwind?: SymfonycastsTailwindConfig,
 *     static_content_generator?: StaticContentGeneratorConfig,
 *     stimulus?: StimulusConfig,
 *     monolog?: MonologConfig,
 *     twig_extra?: TwigExtraConfig,
 *     presta_sitemap?: PrestaSitemapConfig,
 *     flow_telemetry?: FlowTelemetryConfig,
 *     "when@dev"?: array{
 *         imports?: ImportsConfig,
 *         parameters?: ParametersConfig,
 *         services?: ServicesConfig,
 *         framework?: FrameworkConfig,
 *         twig?: TwigConfig,
 *         web_profiler?: WebProfilerConfig,
 *         symfonycasts_tailwind?: SymfonycastsTailwindConfig,
 *         static_content_generator?: StaticContentGeneratorConfig,
 *         stimulus?: StimulusConfig,
 *         monolog?: MonologConfig,
 *         twig_extra?: TwigExtraConfig,
 *         presta_sitemap?: PrestaSitemapConfig,
 *         flow_telemetry?: FlowTelemetryConfig,
 *     },
 *     "when@prod"?: array{
 *         imports?: ImportsConfig,
 *         parameters?: ParametersConfig,
 *         services?: ServicesConfig,
 *         framework?: FrameworkConfig,
 *         twig?: TwigConfig,
 *         symfonycasts_tailwind?: SymfonycastsTailwindConfig,
 *         static_content_generator?: StaticContentGeneratorConfig,
 *         stimulus?: StimulusConfig,
 *         monolog?: MonologConfig,
 *         twig_extra?: TwigExtraConfig,
 *         presta_sitemap?: PrestaSitemapConfig,
 *         flow_telemetry?: FlowTelemetryConfig,
 *     },
 *     "when@test"?: array{
 *         imports?: ImportsConfig,
 *         parameters?: ParametersConfig,
 *         services?: ServicesConfig,
 *         framework?: FrameworkConfig,
 *         twig?: TwigConfig,
 *         web_profiler?: WebProfilerConfig,
 *         symfonycasts_tailwind?: SymfonycastsTailwindConfig,
 *         static_content_generator?: StaticContentGeneratorConfig,
 *         stimulus?: StimulusConfig,
 *         monolog?: MonologConfig,
 *         twig_extra?: TwigExtraConfig,
 *         presta_sitemap?: PrestaSitemapConfig,
 *         flow_telemetry?: FlowTelemetryConfig,
 *         playwright?: PlaywrightConfig,
 *     },
 *     ...<string, ExtensionType|array{ // extra keys must follow the when@%env% pattern or match an extension alias
 *         imports?: ImportsConfig,
 *         parameters?: ParametersConfig,
 *         services?: ServicesConfig,
 *         ...<string, ExtensionType>,
 *     }>
 * }
 */
final class App
{
    /**
     * @param ConfigType $config
     *
     * @psalm-return ConfigType
     */
    public static function config(array $config): array
    {
        /** @var ConfigType $config */
        $config = AppReference::config($config);

        return $config;
    }
}

namespace Symfony\Component\Routing\Loader\Configurator;

/**
 * This class provides array-shapes for configuring the routes of an application.
 *
 * Example:
 *
 *     ```php
 *     // config/routes.php
 *     namespace Symfony\Component\Routing\Loader\Configurator;
 *
 *     return Routes::config([
 *         'controllers' => [
 *             'resource' => 'routing.controllers',
 *         ],
 *     ]);
 *     ```
 *
 * @psalm-type RouteConfig = array{
 *     path: string|array<string,string>,
 *     controller?: string,
 *     template?: string,
 *     redirect_to_route?: string,
 *     redirect_to?: string,
 *     methods?: string|list<string>,
 *     requirements?: array<string,string>,
 *     defaults?: array<string,mixed>,
 *     options?: array<string,mixed>,
 *     host?: string|array<string,string>,
 *     schemes?: string|list<string>,
 *     condition?: string,
 *     add_condition?: string,
 *     locale?: string,
 *     format?: string,
 *     utf8?: bool,
 *     stateless?: bool,
 *     firewall?: string,
 * }
 * @psalm-type ImportConfig = array{
 *     resource: string,
 *     type?: string,
 *     exclude?: string|list<string>,
 *     prefix?: string|array<string,string>,
 *     name_prefix?: string,
 *     trailing_slash_on_root?: bool,
 *     controller?: string,
 *     methods?: string|list<string>,
 *     requirements?: array<string,string>,
 *     defaults?: array<string,mixed>,
 *     options?: array<string,mixed>,
 *     host?: string|array<string,string>,
 *     schemes?: string|list<string>,
 *     condition?: string,
 *     add_condition?: string,
 *     locale?: string,
 *     format?: string,
 *     utf8?: bool,
 *     stateless?: bool,
 *     firewall?: string,
 * }
 * @psalm-type AliasConfig = array{
 *     alias: string,
 *     deprecated?: array{package:string, version:string, message?:string},
 * }
 * @psalm-type RoutesConfig = array{
 *     "when@dev"?: array<string, RouteConfig|ImportConfig|AliasConfig>,
 *     "when@prod"?: array<string, RouteConfig|ImportConfig|AliasConfig>,
 *     "when@test"?: array<string, RouteConfig|ImportConfig|AliasConfig>,
 *     ...<string, RouteConfig|ImportConfig|AliasConfig>
 * }
 */
final class Routes
{
    /**
     * @param RoutesConfig $config
     *
     * @psalm-return RoutesConfig
     */
    public static function config(array $config): array
    {
        return $config;
    }
}
