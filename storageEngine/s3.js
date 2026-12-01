const { S3Client, GetObjectCommand, DeleteObjectCommand } = require('@aws-sdk/client-s3');
const { Upload } = require('@aws-sdk/lib-storage');
const fs = require("fs");
const log4js = require('log4js');

const logLevel = process.env.LOG_LEVEL ? process.env.LOG_LEVEL : 'info';
log4js.configure({
    levels: {
        AUDIT: { value: Number.MAX_VALUE - 1, colour: 'yellow' }
    },
    appenders: { out: { type: 'stdout', layout: { type: 'basic' } } },
    categories: { default: { appenders: ['out'], level: logLevel.toUpperCase() } }
});
let version = require('../package.json').version;
const loggerName = process.env.HOSTNAME ? `[${process.env.DATA_STACK_NAMESPACE}] [${process.env.HOSTNAME}] [STORAGE_ENGINE ${version}]` : `[STORAGE_ENGINE ${version}]`;
let logger = log4js.getLogger(loggerName);


// One client per call with the caller's credentials (v2 mutated the global AWS.config instead).
// Without explicit keys the SDK's default credential chain is used, as v2 did.
// v2 compatibility: no region -> AWS_REGION / AWS_DEFAULT_REGION / us-east-1 (v3 throws "Region is missing"),
// and follow S3 region redirects for buckets in another region (v2 did this automatically).
function getClient(data) {
    const config = {
        region: data.region || process.env.AWS_REGION || process.env.AWS_DEFAULT_REGION || 'us-east-1',
        followRegionRedirects: true
    };
    if (data.accessKeyId && data.secretAccessKey) {
        config.credentials = {
            accessKeyId: data.accessKeyId,
            secretAccessKey: data.secretAccessKey
        };
    }
    return new S3Client(config);
}

// v2 errors carried err.code / err.statusCode; v3 has err.name / err.$metadata.httpStatusCode. Keep the v2 fields.
function withV2ErrorFields(err) {
    if (err && err.$metadata) {
        if (err.code === undefined) err.code = err.name;
        if (err.statusCode === undefined) err.statusCode = err.$metadata.httpStatusCode;
    }
    return err;
}

// Never log credentials: keep only the last 4 characters of the access key id.
function maskKey(key) {
    if (!key) return key;
    return key.length > 4 ? `****${key.slice(-4)}` : '****';
}


let e = {};


e.uploadFile = async (data) => {
    try {
        logger.debug(`Uploading file to S3 Bucket : ${data.file.metadata.fileName}`);
        logger.debug(JSON.stringify({
            accessKeyId: maskKey(data.accessKeyId),
            secretAccessKey: data.secretAccessKey ? '****' : undefined,
            region: data.region,
            bucket: data.bucket
        }));

        let s3 = getClient(data);

        let uploadParams = {
            Bucket: data.bucket,
            Key: data.file.fileName,
            Metadata: {
                'data_stack_filename': data.file.metadata.filename,
                'data_stack_app': data.appName,
                'data_stack_dataServiceId': data.serviceId,
                'data_stack_dataServiceName': data.serviceName
            }
        };

        let stream = fs.createReadStream(data.file.path);
        stream.on('error', (err) => {
            logger.error('Error streaming file :: ', err)
        });

        uploadParams.Body = stream;

        // lib-storage Upload = v2 s3.upload(): streams of unknown length, multipart above 5MB
        let uploadedFile = await new Upload({ client: s3, params: uploadParams }).done();

        logger.info(`Upload Success :: ${JSON.stringify(uploadedFile.Location)}`);
    } catch (err) {
        logger.error(`Error uploading file to S3 :: ${err}`);
    }
};


e.downloadFileBuffer = async (data) => {
    try {
        logger.debug(`Downloading File from S3 :: ${data.fileName}`);
        logger.trace(JSON.stringify({
            accessKeyId: maskKey(data.accessKeyId),
            secretAccessKey: data.secretAccessKey ? '****' : undefined,
            region: data.region,
            bucket: data.bucket
        }));

        let s3 = getClient(data);

        let readParams = {
            Bucket: data.bucket,
            Key: data.fileName
        };

        let response;
        try {
            response = await s3.send(new GetObjectCommand(readParams));
        } catch (err) {
            logger.error(`Error downloading file from S3 :: ${data.fileName} :: ${err.message}`);
            throw withV2ErrorFields(err);
        }
        let readStream = response.Body;

        return new Promise((resolve, reject) => {
            let chunks = [];
            readStream.on('data', (data) => {
                chunks.push(data);
            });
            readStream.on('end', () => {
                var chunk = Buffer.concat(chunks);
                logger.debug(`Downloaded buffer from S3 :: ${data.fileName}`);
                resolve(chunk);
            });
            readStream.on('error', (err) => {
                logger.error(`Error downloading file from S3 :: ${data.fileName} :: ${err.message}`);
                reject(withV2ErrorFields(err));
            })
        });
    } catch (err) {
        if (err && err.$metadata) throw err; // S3 error response: reject with it unchanged, as v2's stream did
        logger.error(`Error downloading file as buffer from S3 :: ${data.fileName} :: ${err.message}`);
        throw new Error(err);
    }
};


e.deleteFile = async (data) => {
    try {
        logger.debug(`Deleting File from S3 :: ${data.fileName}`);
        logger.trace(JSON.stringify({
            accessKeyId: maskKey(data.accessKeyId),
            secretAccessKey: data.secretAccessKey ? '****' : undefined,
            region: data.region,
            bucket: data.bucket
        }));

        let s3 = getClient(data);

        let deleteParams = {
            Bucket: data.bucket,
            Key: data.fileName
        };

        await s3.send(new DeleteObjectCommand(deleteParams));
        logger.info(`File deleted in S3`);

    } catch (err) {
        logger.error(`Error deleting file from S3 :: ${data.fileName} :: ${err.message}`);
        throw new Error(err);
    }
};


module.exports = e;
