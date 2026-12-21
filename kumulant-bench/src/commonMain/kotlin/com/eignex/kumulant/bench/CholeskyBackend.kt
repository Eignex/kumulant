package com.eignex.kumulant.bench

import com.eignex.koblas.koblas

internal fun reportCholeskyBackend() {
    println("Cholesky backend: ${koblas.name}")
    println("Cholesky vendor: ${koblas.vendor?.vendorName ?: "none"}")
}
