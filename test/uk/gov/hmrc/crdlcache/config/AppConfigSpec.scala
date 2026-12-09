/*
 * Copyright 2025 HM Revenue & Customs
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package uk.gov.hmrc.crdlcache.config

import org.scalatest.Inside
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.must.Matchers
import play.api.Configuration
import uk.gov.hmrc.crdlcache.config.JobConfig.CodeListJob
import uk.gov.hmrc.crdlcache.models.CodeListCode.{BC08, BC36, HMRCBC36}
import uk.gov.hmrc.crdlcache.models.CodeListOrigin.SEED
import uk.gov.hmrc.crdlcache.models.DomainPhase.{Excise42, VPD2026}

import java.time.LocalDate

class AppConfigSpec extends AnyFlatSpec with Matchers with Inside {
  "AppConfig" should "load mandatory app configuration from Configuration" in {
    val appConfig = new AppConfig(
      Configuration(
        "appName"                                            -> "crdl-cache",
        "microservice.services.dps-api.host"                 -> "localhost",
        "microservice.services.dps-api.port"                 -> 7255,
        "microservice.services.dps-api.ref-data-path"        -> "views/iv_crdl_reference_data",
        "microservice.services.dps-api.customs-offices-path" -> "views/iv_crdl_customs_office",
        "microservice.services.dps-api.clientId"             -> "abc123",
        "microservice.services.dps-api.clientSecret"         -> "def456",
        "last-updated-date.default"                          -> "2025-11-01",
        "customsOfficesPageSize"                             -> "50",
        "import-codelists.schedule"                          -> "*/10 * * * * ?",
        "import-pd-lists.schedule"                           -> "*/10 * * * * ?",
        "import-correspondence-lists.schedule"               -> "*/10 * * * * ?",
        "import-offices.schedule"                            -> "*/10 * * * * ?",
        "import-pd-lists.phase"                              -> "P6",
        "import-pd-lists.domain"                             -> "NCTS",
        "import-offices.phase"                               -> "P6",
        "import-offices.domain"                              -> "NCTS",
        "jobs.import-seed-codelists" -> Map(
          "type"     -> "CODE_LIST",
          "schedule" -> "0 30 23 ? * Tue",
          "excise" -> Map(
            "domain" -> "Excise",
            "phase"  -> "FS4.2",
            "lists" -> List(
              Map("code" -> "BC08", "origin" -> "SEED", "keyProperty" -> "CountryCode"),
              Map("code" -> "BC36", "origin" -> "SEED", "keyProperty" -> "ExciseProductCode")
            )
          ),
          "vaping-duty" -> Map(
            "domain" -> "Excise-VapingDuty",
            "phase"  -> "HMRC2026",
            "lists" -> List(
              Map(
                "code"        -> "HMRCBC36",
                "origin"      -> "SEED",
                "keyProperty" -> "ExciseProductCode"
              )
            )
          )
        )
      )
    )

    appConfig.appName mustBe "crdl-cache"

    appConfig.dpsUrl mustBe "http://localhost:7255"
    appConfig.dpsRefDataPath mustBe "views/iv_crdl_reference_data"
    appConfig.dpsCustomsOfficesPath mustBe "views/iv_crdl_customs_office"
    appConfig.dpsClientId mustBe "abc123"
    appConfig.dpsClientSecret mustBe "def456"

    appConfig.defaultLastUpdated mustBe LocalDate.of(2025, 11, 1)

    inside(appConfig.jobConfigs.head) { case CodeListJob(name, schedule, lists) =>
      name mustBe "import-seed-codelists"
      schedule mustBe "0 30 23 ? * Tue"
      lists must contain allOf (
        CodeListConfig(VPD2026, HMRCBC36, SEED, "ExciseProductCode"),
        CodeListConfig(Excise42, BC08, SEED, "CountryCode"),
        CodeListConfig(Excise42, BC36, SEED, "ExciseProductCode")
      )
    }
  }
}
