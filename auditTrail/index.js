let e = {};
const _ = require('lodash')
const mongoose = require("mongoose");

function isValue(a) {
    return a == null || !(typeof a == 'object');
}

function isArray(a) {
    return Array.isArray(a);
}

function isEqual(a, b) {
    return (_.isEqual(a, b));
}

// bson 4 (Mongoose 6) ObjectIds had no own keys, so getDiff always skipped them. bson 7 (Mongoose 9)
// ObjectIds keep their bytes in own keys, and doc.toJSON() returns the document's own ObjectId
// instances, so walking into them would delete those keys from the live document. Skip them as before.
function isObjectId(a) {
    return a != null && typeof a == 'object' && a._bsontype === 'ObjectId';
}

function getDiff(a, b, oldData, newData) {
    if (a === null || b === null) {
        Object.assign(oldData, a);
        Object.assign(newData, b);
    }
    else if (typeof a == "object" && typeof b == "object") {
        Object.keys(a).forEach(_ka => {
            if (typeof b[_ka] == 'undefined') {
                oldData[_ka] = a[_ka];
                newData[_ka] = null;
            } else if (isValue(a[_ka]) || isArray(a[_ka])) {
                if (!isEqual(a[_ka], b[_ka])) {
                    oldData[_ka] = a[_ka];
                    newData[_ka] = b[_ka];
                }
                delete b[_ka];
            } else if (isObjectId(a[_ka]) || isObjectId(b[_ka])) {
                delete b[_ka];
            } else {
                oldData[_ka] = {};
                newData[_ka] = {};
                getDiff(a[_ka], b[_ka], oldData[_ka], newData[_ka]);
                if (_.isEmpty(oldData[_ka])) delete oldData[_ka];
                if (_.isEmpty(newData[_ka])) delete newData[_ka];
                delete b[_ka];
            }
        });
        Object.keys(b).forEach(_kb => {
            oldData[_kb] = null;
            newData[_kb] = b[_kb];
        });
    }
}

// Works on Mongoose 6 (hook gets next, req) and Mongoose 9 (no next; hook gets req and may return a promise).
e.getAuditPreSaveHook = (collectionName)=> {
    return function(arg0, arg1){
        const next = typeof arg0 === 'function' ? arg0 : null;
        const req = next ? arg1 : arg0;
        const run = async () => {
            if(req){
                let data = {};
                data.user = null
                data.txnId = null
                if (req && req.headers ) {
                    data.txnId = req.headers.TxnId || req.headers.txnId;
                    data.user = req.headers.User || req.headers.user;
                }
                data.timestamp = new Date();
                data.data = {};
                if(this._id){
                    const doc = await mongoose.connection.db.collection(collectionName).findOne({_id: this._id});
                    data.data.old = doc ? doc : null;
                }
                this._auditData = data;
            }
        };
        if (next) {
            run().then(() => next(), err => next(err));
            return;
        }
        return run();
    };
};

e.getAuditPostSaveHook = (collectionName,client,queueName)=>{
    return function(doc){
        if(doc._auditData){
            let oldData = doc._auditData.data.old;
            let newData = doc.toJSON();
            delete doc._auditData.data;
            let auditData = doc._auditData;
            auditData.colName = collectionName;
            auditData._metadata = {};
            auditData._metadata.deleted = false;
            auditData.data = {};
            auditData.data.app = doc.app;
            auditData.data._id = doc._id;
            auditData.data.new = {};
            auditData.data.old = {};
            auditData._metadata.createdAt = new Date();
            auditData._metadata.lastUpdated = new Date();
            getDiff(oldData, newData, auditData.data.old, auditData.data.new);
            if(!_.isEqual(auditData.data.old, auditData.data.new))
                client.publish(queueName, JSON.stringify(auditData));
        }
    };
};

// Mongoose 6: register with schema.pre('remove', ...); the hook gets (next, req).
// Mongoose 9: register with schema.pre('deleteOne', { document: true, query: false }, ...); the hook gets (doc, req).
e.getAuditPreRemoveHook = ()=>{
    return function(arg0, arg1){
        const next = typeof arg0 === 'function' ? arg0 : null;
        const req = arg1;
        if(req){
            let data = {};
            data.user = null
            data.txnId = null
            if (req && req.headers ) {
                data.txnId = req.headers.TxnId || req.headers.txnId;
                data.user = req.headers.User || req.headers.user;
            }
            data.timestamp = new Date();
            data.data = {};
            data._metadata = {};
            data._metadata.createdAt = new Date();
            data._metadata.lastUpdated = new Date();
            data.data.new = null;
            data.data.old = this.toJSON();
            data.data._id = this._id;
            data.data.app = this.app;
            data._metadata.deleted = false;
            this._auditData = data;
        }
        if (next) next();
    };
};

e.getAuditPostRemoveHook = (collectionName,client,queueName)=>{
    return function(doc){
        if(doc._auditData){
            doc._auditData.colName = collectionName;
            client.publish(queueName, JSON.stringify(doc._auditData));}
    };
};

module.exports = e;
