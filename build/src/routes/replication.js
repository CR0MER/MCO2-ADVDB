const express = require('express');
const router = express.Router();
const replicationController = require('../controllers/replication_controller.js');

router.post('/insert', replicationController.insertRecord);
router.post('/update', replicationController.updateRecord);
router.post('/delete', replicationController.deleteRecord);
router.get('/read',    replicationController.readRecord);

module.exports = router;

