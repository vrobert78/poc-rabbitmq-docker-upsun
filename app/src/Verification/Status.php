<?php

namespace App\Verification;

enum Status: string
{
    case Pass = 'PASS';
    case Warn = 'WARN';
    case Fail = 'FAIL';
    case Skip = 'SKIP';
    case Info = 'INFO';
}
