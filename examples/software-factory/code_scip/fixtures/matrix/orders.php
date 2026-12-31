<?php
function retry(int $n) {}
function run($svc) {
    /* π 🧪 */ retry(1);
    $svc->retry(2);
}
