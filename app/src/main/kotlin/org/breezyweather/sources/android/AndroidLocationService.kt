/*
 * This file is part of Breezy Weather.
 *
 * Breezy Weather is free software: you can redistribute it and/or modify it
 * under the terms of the GNU Lesser General Public License as published by the
 * Free Software Foundation, version 3 of the License.
 *
 * Breezy Weather is distributed in the hope that it will be useful, but
 * WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY
 * or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Lesser General Public
 * License for more details.
 *
 * You should have received a copy of the GNU Lesser General Public License
 * along with Breezy Weather. If not, see <https://www.gnu.org/licenses/>.
 */

package org.breezyweather.sources.android

import android.Manifest
import android.annotation.SuppressLint
import android.content.Context
import android.location.Location
import android.location.LocationManager
import android.os.Build
import android.os.Looper
import androidx.core.location.LocationListenerCompat
import androidx.core.location.LocationManagerCompat
import androidx.core.location.LocationRequestCompat
import io.reactivex.rxjava3.core.Observable
import kotlinx.coroutines.delay
import kotlinx.coroutines.rx3.rxObservable
import org.breezyweather.common.exceptions.LocationAccessOffException
import org.breezyweather.common.exceptions.LocationException
import org.breezyweather.common.extensions.hasPermission
import org.breezyweather.common.source.LocationPositionWrapper
import org.breezyweather.common.source.LocationSource
import org.breezyweather.common.utils.helpers.LogHelper
import javax.inject.Inject
import kotlin.time.Duration.Companion.seconds

@SuppressLint("MissingPermission")
class AndroidLocationService @Inject constructor() : LocationSource {

    override val id = "native"
    override val name = "Android"

    private lateinit var locationManager: LocationManager

    private fun selectBestProvider(): String = when {
        Build.VERSION.SDK_INT >= Build.VERSION_CODES.S &&
            isProviderAvailable(LocationManager.FUSED_PROVIDER) -> LocationManager.FUSED_PROVIDER
        isProviderAvailable(LocationManager.NETWORK_PROVIDER) -> LocationManager.NETWORK_PROVIDER
        isProviderAvailable(LocationManager.GPS_PROVIDER) -> LocationManager.GPS_PROVIDER
        else -> LocationManager.PASSIVE_PROVIDER
    }

    private fun isProviderAvailable(provider: String): Boolean {
        return locationManager.allProviders.contains(provider) &&
            runCatching { locationManager.isProviderEnabled(provider) }.getOrDefault(false)
    }

    override fun requestLocation(context: Context): Observable<LocationPositionWrapper> {
        if (!hasPermissions(context)) {
            LogHelper.log(msg = "Location permissions missing")
            throw LocationException()
        }

        if (!this::locationManager.isInitialized) {
            locationManager = context.getSystemService(Context.LOCATION_SERVICE) as LocationManager
        }

        if (!LocationManagerCompat.isLocationEnabled(locationManager)) {
            LogHelper.log(msg = "Location service not enabled")
            throw LocationAccessOffException()
        }

        val provider = selectBestProvider()
        val quality = if (context.hasPermission(Manifest.permission.ACCESS_FINE_LOCATION)) {
            LocationRequestCompat.QUALITY_HIGH_ACCURACY
        } else {
            LocationRequestCompat.QUALITY_BALANCED_POWER_ACCURACY
        }

        return rxObservable {
            var listener: LocationListenerCompat? = null
            listener = LocationListenerCompat {
                listener?.let { l -> clearLocationUpdates(l) }
                val result = trySend(LocationPositionWrapper(longitude = it.longitude, latitude = it.latitude))
                if (!result.isSuccess) {
                    close(LocationException())
                } else {
                    close()
                }
            }

            try {
                LocationManagerCompat.requestLocationUpdates(
                    locationManager,
                    provider,
                    LocationRequestCompat.Builder(1000).apply {
                        setQuality(quality)
                    }.build(),
                    listener,
                    Looper.getMainLooper()
                )
                delay(TIMEOUT_MILLIS)

                // Fall back to the freshest last known location if it failed to find the location in time
                clearLocationUpdates(listener)
                getLastKnownLocation(locationManager)?.let {
                    send(LocationPositionWrapper(it.latitude, it.longitude))
                } ?: run {
                    throw LocationException()
                }
            } finally {
                clearLocationUpdates(listener)
            }
        }
    }

    private fun clearLocationUpdates(listener: LocationListenerCompat) {
        locationManager.removeUpdates(listener)
    }

    override val permissions: Array<String>
        get() = arrayOf(
            Manifest.permission.ACCESS_COARSE_LOCATION,
            Manifest.permission.ACCESS_FINE_LOCATION
        )

    companion object {
        private val TIMEOUT_MILLIS = 15.seconds.inWholeMilliseconds

        private fun getLastKnownLocation(
            locationManager: LocationManager,
        ): Location? {
            val providers = buildList {
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
                    add(LocationManager.FUSED_PROVIDER)
                }
                add(LocationManager.NETWORK_PROVIDER)
                add(LocationManager.GPS_PROVIDER)
                add(LocationManager.PASSIVE_PROVIDER)
            }
            return providers
                .filter { locationManager.allProviders.contains(it) }
                .mapNotNull { runCatching { locationManager.getLastKnownLocation(it) }.getOrNull() }
                .maxByOrNull { it.elapsedRealtimeNanos }
        }
    }
}
