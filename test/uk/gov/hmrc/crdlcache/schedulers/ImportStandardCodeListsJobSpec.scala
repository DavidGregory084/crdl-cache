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

package uk.gov.hmrc.crdlcache.schedulers

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.mockito.ArgumentMatchers.{any, anyLong, eq as equalTo}
import org.mockito.Mockito
import org.mockito.Mockito.*
import org.mongodb.scala.{ClientSession, MongoClient, MongoDatabase, SingleObservable}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.concurrent.{IntegrationPatience, ScalaFutures}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.must.Matchers
import org.scalatestplus.mockito.MockitoSugar
import play.api.libs.json.Json
import uk.gov.hmrc.crdlcache.config.JobConfig.CodeListJob
import uk.gov.hmrc.crdlcache.config.{AppConfig, CodeListConfig}
import uk.gov.hmrc.crdlcache.connectors.DpsConnector
import uk.gov.hmrc.crdlcache.models.*
import uk.gov.hmrc.crdlcache.models.CodeListCode.{BC08, BC36, BC66}
import uk.gov.hmrc.crdlcache.models.CodeListOrigin.SEED
import uk.gov.hmrc.crdlcache.models.DomainPhase.Excise42
import uk.gov.hmrc.crdlcache.models.Instruction.{InvalidateEntry, RecordMissingEntry, UpsertEntry}
import uk.gov.hmrc.crdlcache.models.Operation.Update
import uk.gov.hmrc.crdlcache.models.dps.codelist
import uk.gov.hmrc.crdlcache.models.dps.codelist.*
import uk.gov.hmrc.crdlcache.models.errors.MongoError
import uk.gov.hmrc.crdlcache.repositories.{LastUpdatedRepository, StandardCodeListsRepository}
import uk.gov.hmrc.mongo.MongoComponent
import uk.gov.hmrc.mongo.lock.{Lock, MongoLockRepository}

import java.time.{Clock, Instant, LocalDate, ZoneOffset}
import scala.concurrent.{ExecutionContext, Future}

class ImportStandardCodeListsJobSpec
  extends AnyFlatSpec
  with Matchers
  with MockitoSugar
  with ScalaFutures
  with IntegrationPatience
  with BeforeAndAfterEach {
  private val mongoComponent        = mock[MongoComponent]
  private val mongoClient           = mock[MongoClient]
  private val mongoDatabase         = mock[MongoDatabase]
  private val clientSession         = mock[ClientSession]
  private val lockRepository        = mock[MongoLockRepository]
  private val lastUpdatedRepository = mock[LastUpdatedRepository]
  private val codeListsRepository   = mock[StandardCodeListsRepository]
  private val dpsConnector          = mock[DpsConnector]
  private val appConfig             = mock[AppConfig]
  private val fixedInstant          = Instant.parse("2025-06-03T00:00:00Z")
  private val clock                 = Clock.fixed(fixedInstant, ZoneOffset.UTC)

  given ActorSystem      = ActorSystem("test")
  given ExecutionContext = ExecutionContext.global

  private val jobConfig: CodeListJob = CodeListJob(
    "import-seed-codelists",
    "0 30 23 ? * Tue",
    List(
      CodeListConfig(Excise42, BC08, SEED, "CountryCode"),
      CodeListConfig(Excise42, BC66, SEED, "ExciseProductsCategoryCode")
    )
  )

  private val codeListsJob = new ImportStandardCodeListsJob(
    jobConfig,
    mongoComponent,
    lockRepository,
    lastUpdatedRepository,
    codeListsRepository,
    dpsConnector,
    appConfig,
    clock
  )

  private val snapshotsPage1 = CodeListResponse(
    List(
      DpsCodeListSnapshot(
        BC08,
        "Country",
        1,
        List(
          DpsCodeListEntry(
            List(
              DataItem("CountryCode", Some("BL")),
              codelist.DataItem("Action_Operation", Some("U")),
              codelist.DataItem("Action_ActivationDate", Some("17-01-2024")),
              codelist.DataItem("Action_ActionIdentification", Some("823")),
              codelist.DataItem("Action_ResponsibleDataManager", None),
              codelist.DataItem("Action_ModificationDateAndTime", Some("17-01-2024"))
            ),
            List(LanguageDescription("en", "Saint Barthélemy"))
          ),
          DpsCodeListEntry(
            List(
              codelist.DataItem("CountryCode", Some("BM")),
              codelist.DataItem("Action_Operation", Some("C")),
              codelist.DataItem("Action_ActivationDate", Some("17-01-2024")),
              codelist.DataItem("Action_ActionIdentification", Some("824")),
              codelist.DataItem("Action_ResponsibleDataManager", None),
              codelist.DataItem("Action_ModificationDateAndTime", Some("17-01-2024"))
            ),
            List(codelist.LanguageDescription("en", "Bermuda"))
          )
        )
      )
    )
  )

  private val snapshotsPage2 = codelist.CodeListResponse(
    List(
      DpsCodeListSnapshot(
        BC08,
        "Country",
        2,
        List(
          DpsCodeListEntry(
            List(
              codelist.DataItem("CountryCode", Some("AD")),
              codelist.DataItem("Action_Operation", Some("C")),
              codelist.DataItem("Action_ActivationDate", Some("17-01-2024")),
              codelist.DataItem("Action_ActionIdentification", Some("1027")),
              codelist.DataItem("Action_ResponsibleDataManager", None),
              codelist.DataItem("Action_ModificationDateAndTime", Some("17-01-2024"))
            ),
            List(codelist.LanguageDescription("en", "Andorra"))
          ),
          DpsCodeListEntry(
            List(
              codelist.DataItem("CountryCode", Some("BL")),
              codelist.DataItem("Action_Operation", Some("I")),
              codelist.DataItem("Action_ActivationDate", Some("17-01-2024")),
              codelist.DataItem("Action_ActionIdentification", Some("823")),
              codelist.DataItem("Action_ResponsibleDataManager", None),
              codelist.DataItem("Action_ModificationDateAndTime", Some("17-01-2024"))
            ),
            List(codelist.LanguageDescription("en", "Saint Barthélemy"))
          ),
          DpsCodeListEntry(
            List(
              codelist.DataItem("CountryCode", Some("CX")),
              codelist.DataItem("Action_Operation", Some("C")),
              codelist.DataItem("Action_ActivationDate", Some("17-01-2024")),
              codelist.DataItem("Action_ActionIdentification", Some("848")),
              codelist.DataItem("Action_ResponsibleDataManager", None),
              codelist.DataItem("Action_ModificationDateAndTime", Some("17-01-2024"))
            ),
            List(codelist.LanguageDescription("en", "Christmas Island"))
          ),
          DpsCodeListEntry(
            List(
              codelist.DataItem("CountryCode", Some("CY")),
              codelist.DataItem("Action_Operation", Some("C")),
              codelist.DataItem("Action_ActivationDate", Some("17-01-2024")),
              codelist.DataItem("Action_ActionIdentification", Some("849")),
              codelist.DataItem("Action_ResponsibleDataManager", None),
              codelist.DataItem("Action_ModificationDateAndTime", Some("17-01-2024"))
            ),
            List(codelist.LanguageDescription("en", "Cyprus"))
          )
        )
      )
    )
  )

  override def beforeEach(): Unit = {
    reset(
      mongoComponent,
      mongoClient,
      mongoDatabase,
      clientSession,
      lockRepository,
      lastUpdatedRepository,
      codeListsRepository,
      dpsConnector,
      appConfig
    )

    // Job lock
    val mockLock = mock[Lock]
    when(lockRepository.takeLock(any(), any(), any())).thenReturn(Future.successful(Some(mockLock)))
    when(lockRepository.releaseLock(any(), any())).thenReturn(Future.unit)

    // Transactions
    when(mongoComponent.client).thenReturn(mongoClient)
    when(mongoComponent.database).thenReturn(mongoDatabase)
    when(mongoClient.startSession(any())).thenReturn(SingleObservable(clientSession))
    when(clientSession.commitTransaction())
      .thenAnswer(_ => Source.empty[Void].runWith(Sink.asPublisher(fanout = false)))
    when(clientSession.abortTransaction())
      .thenAnswer(_ => Source.empty[Void].runWith(Sink.asPublisher(fanout = false)))

    when(codeListsRepository.countEntries(any(), any(), any(), any()))
      .thenReturn(Future.successful(0))
  }

  "ImportCodeListsJob.importCodeLists" should "import the configured codelists when there is no last updated date stored" in {
    val lastUpdated        = LocalDate.of(2025, 3, 12)
    val lastUpdatedInstant = lastUpdated.atStartOfDay(ZoneOffset.UTC).toInstant

    // Last updated date
    when(appConfig.defaultLastUpdated).thenReturn(lastUpdated)

    when(lastUpdatedRepository.fetchLastUpdated(any(), any(), any()))
      .thenReturn(Future.successful(None))

    when(
      lastUpdatedRepository.setLastUpdated(
        equalTo(clientSession),
        any(),
        anyLong(),
        equalTo(Some(Excise42.phase)),
        equalTo(Some(Excise42.domain)),
        equalTo(fixedInstant)
      )
    )
      .thenReturn(Future.unit)

    // Codelist manipulation
    when(
      codeListsRepository.fetchEntryKeys(
        equalTo(clientSession),
        equalTo(BC08),
        equalTo(Some(Excise42.phase)),
        equalTo(Some(Excise42.domain))
      )
    )
      .thenReturn(Future.successful(Set.empty[String]))
      .thenReturn(
        Future.successful(Set(CodeListKey("BL", None, None), CodeListKey("BM", None, None)))
      )

    when(codeListsRepository.countEntries(any(), any(), any(), any()))
      .thenReturn(Future.successful(0L))

    // DPS connector responses
    when(
      dpsConnector.fetchCodeListSnapshots(
        equalTo(BC08),
        equalTo(lastUpdatedInstant),
        equalTo(Some(Excise42.phase)),
        equalTo(Some(Excise42.domain))
      )(using any())
    )
      .thenReturn(Source(List(snapshotsPage1, snapshotsPage2)))

    when(
      dpsConnector.fetchCodeListSnapshots(
        equalTo(BC66),
        equalTo(lastUpdatedInstant),
        equalTo(Some(Excise42.phase)),
        equalTo(Some(Excise42.domain))
      )(using any())
    )
      .thenReturn(Source.empty)

    // Instruction execution
    when(codeListsRepository.executeInstructions(equalTo(clientSession), any[List[Instruction]]))
      .thenReturn(Future.unit)

    codeListsJob.importCodeLists().futureValue

    verify(codeListsRepository, times(1)).executeInstructions(
      equalTo(clientSession),
      equalTo(
        List(
          UpsertEntry(
            CodeListEntry(
              BC08,
              "BL",
              "Saint Barthélemy",
              Instant.parse("2024-01-17T00:00:00Z"),
              None,
              Some(Instant.parse("2024-01-17T00:00:00Z")),
              Json.obj(
                "actionIdentification" -> "823"
              ),
              Some(Excise42.phase),
              Some(Excise42.domain)
            )
          ),
          UpsertEntry(
            CodeListEntry(
              BC08,
              "BM",
              "Bermuda",
              Instant.parse("2024-01-17T00:00:00Z"),
              None,
              Some(Instant.parse("2024-01-17T00:00:00Z")),
              Json.obj(
                "actionIdentification" -> "824"
              ),
              Some(Excise42.phase),
              Some(Excise42.domain)
            )
          )
        )
      )
    )

    verify(codeListsRepository, times(2)).executeInstructions(equalTo(clientSession), any())

    // There are two snapshots for BC08
    verify(lastUpdatedRepository, times(2)).setLastUpdated(
      equalTo(clientSession),
      equalTo(BC08),
      anyLong(),
      equalTo(Some(Excise42.phase)),
      equalTo(Some(Excise42.domain)),
      equalTo(fixedInstant)
    )

    // There are no snapshots for BC66
    verify(lastUpdatedRepository, never()).setLastUpdated(
      equalTo(clientSession),
      equalTo(BC66),
      anyLong(),
      equalTo(Some(Excise42.phase)),
      equalTo(Some(Excise42.domain)),
      equalTo(fixedInstant)
    )

    // Two snapshots should have been committed
    verify(clientSession, times(2)).commitTransaction()
  }

  it should "import the configured codelists when there is a last updated record stored" in {
    // Last updated date
    val storedInstant = Instant.parse("2025-03-13T00:00:00Z")

    when(appConfig.defaultLastUpdated).thenReturn(LocalDate.of(2025, 3, 12))

    when(lastUpdatedRepository.fetchLastUpdated(BC08, Some(Excise42.phase), Some(Excise42.domain)))
      .thenReturn(
        Future.successful(
          Some(LastUpdated(BC08, 1, Some(Excise42.phase), Some(Excise42.domain), storedInstant))
        )
      )

    when(lastUpdatedRepository.fetchLastUpdated(BC66, Some(Excise42.phase), Some(Excise42.domain)))
      .thenReturn(
        Future.successful(
          Some(LastUpdated(BC66, 1, Some(Excise42.phase), Some(Excise42.domain), storedInstant))
        )
      )

    when(
      lastUpdatedRepository.setLastUpdated(
        equalTo(clientSession),
        any(),
        anyLong(),
        equalTo(Some(Excise42.phase)),
        equalTo(Some(Excise42.domain)),
        equalTo(fixedInstant)
      )
    )
      .thenReturn(Future.unit)

    // Codelist manipulation
    when(
      codeListsRepository.fetchEntryKeys(
        equalTo(clientSession),
        equalTo(BC08),
        equalTo(Some(Excise42.phase)),
        equalTo(Some(Excise42.domain))
      )
    )
      .thenReturn(Future.successful(Set.empty[String]))
      .thenReturn(
        Future.successful(
          Set(
            CodeListKey("BL", Some(Excise42.phase), Some(Excise42.domain)),
            CodeListKey("BM", Some(Excise42.phase), Some(Excise42.domain))
          )
        )
      )

    when(codeListsRepository.countEntries(any(), any(), any(), any()))
      .thenReturn(Future.successful(0L))

    // DPS connector responses
    when(
      dpsConnector.fetchCodeListSnapshots(
        equalTo(BC08),
        equalTo(storedInstant),
        equalTo(Some(Excise42.phase)),
        equalTo(Some(Excise42.domain))
      )(using any())
    )
      .thenReturn(Source(List(snapshotsPage1, snapshotsPage2)))

    when(
      dpsConnector.fetchCodeListSnapshots(
        equalTo(BC66),
        equalTo(storedInstant),
        equalTo(Some(Excise42.phase)),
        equalTo(Some(Excise42.domain))
      )(using any())
    )
      .thenReturn(Source.empty)

    // Instruction execution
    when(codeListsRepository.executeInstructions(equalTo(clientSession), any[List[Instruction]]))
      .thenReturn(Future.unit)

    codeListsJob.importCodeLists().futureValue

    // There are two snapshots for BC08, but we already have snapshot 1
    verify(codeListsRepository, times(1)).executeInstructions(equalTo(clientSession), any())

    verify(lastUpdatedRepository, times(1)).setLastUpdated(
      equalTo(clientSession),
      equalTo(BC08),
      equalTo(2L),
      equalTo(Some(Excise42.phase)),
      equalTo(Some(Excise42.domain)),
      equalTo(fixedInstant)
    )

    // There are no snapshots for BC66
    verify(lastUpdatedRepository, never()).setLastUpdated(
      equalTo(clientSession),
      equalTo(BC66),
      anyLong(),
      equalTo(Some(Excise42.phase)),
      equalTo(Some(Excise42.domain)),
      equalTo(fixedInstant)
    )

    // Only one snapshot should have been committed
    verify(clientSession, times(1)).commitTransaction()
  }

  it should "roll back when there is an issue importing one of the codelist snapshots" in {
    val lastUpdated        = LocalDate.of(2025, 3, 12)
    val lastUpdatedInstant = lastUpdated.atStartOfDay(ZoneOffset.UTC).toInstant

    // Last updated date
    when(appConfig.defaultLastUpdated).thenReturn(lastUpdated)

    when(lastUpdatedRepository.fetchLastUpdated(any(), any(), any()))
      .thenReturn(Future.successful(None))

    when(
      lastUpdatedRepository.setLastUpdated(
        equalTo(clientSession),
        any(),
        anyLong(),
        equalTo(Some(Excise42.phase)),
        equalTo(Some(Excise42.domain)),
        equalTo(fixedInstant)
      )
    )
      .thenReturn(Future.unit)

    // Codelist manipulation
    when(
      codeListsRepository.fetchEntryKeys(
        equalTo(clientSession),
        equalTo(BC08),
        equalTo(Some(Excise42.phase)),
        equalTo(Some(Excise42.domain))
      )
    )
      .thenReturn(Future.successful(Set.empty[String]))
      .thenReturn(
        Future.successful(
          Set(
            CodeListKey("BL", Some(Excise42.phase), Some(Excise42.domain)),
            CodeListKey("BM", Some(Excise42.phase), Some(Excise42.domain))
          )
        )
      )

    when(codeListsRepository.countEntries(any(), any(), any(), any()))
      .thenReturn(Future.successful(0L))

    // DPS connector responses
    when(
      dpsConnector.fetchCodeListSnapshots(
        equalTo(BC08),
        equalTo(lastUpdatedInstant),
        equalTo(Some(Excise42.phase)),
        equalTo(Some(Excise42.domain))
      )(using any())
    )
      .thenReturn(Source(List(snapshotsPage1, snapshotsPage2)))

    when(
      dpsConnector.fetchCodeListSnapshots(
        equalTo(BC66),
        equalTo(lastUpdatedInstant),
        equalTo(Some(Excise42.phase)),
        equalTo(Some(Excise42.domain))
      )(using any())
    )
      .thenReturn(Source.empty)

    // Instruction execution
    when(codeListsRepository.executeInstructions(equalTo(clientSession), any[List[Instruction]]))
      .thenReturn(Future.unit)
      .thenReturn(Future.failed(MongoError.NotAcknowledged))

    codeListsJob.importCodeLists().futureValue

    verify(codeListsRepository, times(1)).executeInstructions(
      equalTo(clientSession),
      equalTo(
        List(
          UpsertEntry(
            CodeListEntry(
              BC08,
              "BL",
              "Saint Barthélemy",
              Instant.parse("2024-01-17T00:00:00Z"),
              None,
              Some(Instant.parse("2024-01-17T00:00:00Z")),
              Json.obj(
                "actionIdentification" -> "823"
              ),
              Some(Excise42.phase),
              Some(Excise42.domain)
            )
          ),
          UpsertEntry(
            CodeListEntry(
              BC08,
              "BM",
              "Bermuda",
              Instant.parse("2024-01-17T00:00:00Z"),
              None,
              Some(Instant.parse("2024-01-17T00:00:00Z")),
              Json.obj(
                "actionIdentification" -> "824"
              ),
              Some(Excise42.phase),
              Some(Excise42.domain)
            )
          )
        )
      )
    )

    verify(codeListsRepository, times(2)).executeInstructions(equalTo(clientSession), any())

    // There are two snapshots for BC08, but the second snapshot import failed
    verify(lastUpdatedRepository, times(1)).setLastUpdated(
      equalTo(clientSession),
      equalTo(BC08),
      equalTo(1L),
      equalTo(Some(Excise42.phase)),
      equalTo(Some(Excise42.domain)),
      equalTo(fixedInstant)
    )

    // There are no snapshots for BC66
    verify(lastUpdatedRepository, never()).setLastUpdated(
      equalTo(clientSession),
      equalTo(BC66),
      anyLong(),
      equalTo(Some(Excise42.phase)),
      equalTo(Some(Excise42.domain)),
      equalTo(fixedInstant)
    )

    // The first snapshot should have been committed, but the second should be rolled back
    val inOrder = Mockito.inOrder(clientSession)
    inOrder.verify(clientSession, times(1)).commitTransaction()
    inOrder.verify(clientSession, times(1)).abortTransaction()
  }

  "ImportCodeListsJob.processSnapshot" should "produce a list of instructions for a snapshot that contains only new entries" in {
    when(
      codeListsRepository.fetchEntryKeys(
        equalTo(clientSession),
        equalTo(BC08),
        equalTo(Some(Excise42.phase)),
        equalTo(Some(Excise42.domain))
      )
    )
      .thenReturn(Future.successful(Set.empty[String]))

    val codeListConfig = CodeListConfig(Excise42, BC08, SEED, "CountryCode")

    val instructions = codeListsJob
      .processSnapshot(
        clientSession,
        codeListConfig,
        CodeListSnapshot.fromDpsSnapshot(codeListConfig, snapshotsPage1.elements.head),
        Some(Excise42.phase),
        Some(Excise42.domain)
      )
      .futureValue

    instructions.sortBy(ins => (ins.key, ins.activeFrom)) mustBe List(
      UpsertEntry(
        CodeListEntry(
          BC08,
          "BL",
          "Saint Barthélemy",
          Instant.parse("2024-01-17T00:00:00Z"),
          None,
          Some(Instant.parse("2024-01-17T00:00:00Z")),
          Json.obj(
            "actionIdentification" -> "823"
          ),
          Some(Excise42.phase),
          Some(Excise42.domain)
        )
      ),
      UpsertEntry(
        CodeListEntry(
          BC08,
          "BM",
          "Bermuda",
          Instant.parse("2024-01-17T00:00:00Z"),
          None,
          Some(Instant.parse("2024-01-17T00:00:00Z")),
          Json.obj(
            "actionIdentification" -> "824"
          ),
          Some(Excise42.phase),
          Some(Excise42.domain)
        )
      )
    )

  }

  it should "produce a list of instructions for a snapshot which contains invalidations and missing entries" in {
    when(
      codeListsRepository.fetchEntryKeys(
        equalTo(clientSession),
        equalTo(BC08),
        equalTo(Some(Excise42.phase)),
        equalTo(Some(Excise42.domain))
      )
    )
      .thenReturn(
        Future.successful(
          Set(
            CodeListKey("BL", Some(Excise42.phase), Some(Excise42.domain)),
            CodeListKey("BM", Some(Excise42.phase), Some(Excise42.domain))
          )
        )
      )

    val codeListConfig = CodeListConfig(Excise42, BC08, SEED, "CountryCode")

    val instructions = codeListsJob
      .processSnapshot(
        clientSession,
        codeListConfig,
        CodeListSnapshot.fromDpsSnapshot(codeListConfig, snapshotsPage2.elements.head),
        Some(Excise42.phase),
        Some(Excise42.domain)
      )
      .futureValue

    instructions.sortBy(ins => (ins.key, ins.activeFrom)) mustBe List(
      UpsertEntry(
        CodeListEntry(
          BC08,
          "AD",
          "Andorra",
          Instant.parse("2024-01-17T00:00:00Z"),
          None,
          Some(Instant.parse("2024-01-17T00:00:00Z")),
          Json.obj(
            "actionIdentification" -> "1027"
          ),
          Some(Excise42.phase),
          Some(Excise42.domain)
        )
      ),
      InvalidateEntry(
        CodeListEntry(
          BC08,
          "BL",
          "Saint Barthélemy",
          Instant.parse("2024-01-17T00:00:00Z"),
          None,
          Some(Instant.parse("2024-01-17T00:00:00Z")),
          Json.obj(
            "actionIdentification" -> "823"
          ),
          Some(Excise42.phase),
          Some(Excise42.domain)
        )
      ),
      RecordMissingEntry(
        BC08,
        "BM",
        Some(Excise42.phase),
        Some(Excise42.domain),
        fixedInstant
      ),
      UpsertEntry(
        CodeListEntry(
          BC08,
          "CX",
          "Christmas Island",
          Instant.parse("2024-01-17T00:00:00Z"),
          None,
          Some(Instant.parse("2024-01-17T00:00:00Z")),
          Json.obj(
            "actionIdentification" -> "848"
          ),
          Some(Excise42.phase),
          Some(Excise42.domain)
        )
      ),
      UpsertEntry(
        CodeListEntry(
          BC08,
          "CY",
          "Cyprus",
          Instant.parse("2024-01-17T00:00:00Z"),
          None,
          Some(Instant.parse("2024-01-17T00:00:00Z")),
          Json.obj(
            "actionIdentification" -> "849"
          ),
          Some(Excise42.phase),
          Some(Excise42.domain)
        )
      )
    )
  }

  it should "pick the latest entry by modification date and action identification when there are duplicate entries for a given key and activation date" in {
    when(
      codeListsRepository.fetchEntryKeys(
        equalTo(clientSession),
        equalTo(BC36),
        equalTo(Some(Excise42.phase)),
        equalTo(Some(Excise42.domain))
      )
    )
      .thenReturn(
        Future.successful(Set(CodeListKey("E470", Some(Excise42.phase), Some(Excise42.domain))))
      )

    val codeListConfig = CodeListConfig(Excise42, BC36, SEED, "ExciseProductCode")

    val instructions = codeListsJob
      .processSnapshot(
        clientSession,
        codeListConfig,
        CodeListSnapshot(
          BC36,
          "ExciseProducts",
          1,
          Set(
            CodeListSnapshotEntry(
              "E470",
              "Heavy fuel oil falling within CN codes 2710 19 62, 2710 19 66, 2710 19 67, 2710 20 32 and 2710 20 38 (Article 20(1)(c) of Directive 2003/96/EC)",
              Instant.parse("2023-11-02T00:00:00Z"),
              Some(Instant.parse("2023-10-31T00:00:00Z")),
              Some(Update),
              None,
              Json.obj(
                "actionIdentification" -> "1093"
              ),
              Some(Excise42.phase),
              Some(Excise42.domain)
            ),
            CodeListSnapshotEntry(
              "E470",
              "Heavy fuel oil falling within CN codes 2710 19 62, 2710 19 66, 2710 19 67, 2710 20 32 and 2710 20 38 (Article 20(1)(c) of Directive 2003/96/EC)",
              Instant.parse("2023-11-02T00:00:00Z"),
              Some(Instant.parse("2023-11-01T00:00:00Z")),
              Some(Update),
              None,
              Json.obj(
                "actionIdentification" -> "1096"
              ),
              Some(Excise42.phase),
              Some(Excise42.domain)
            ),
            CodeListSnapshotEntry(
              "E470",
              "Heavy fuel oil falling within CN codes 2710 19 62, 2710 19 66, 2710 19 67, 2710 20 32 and 2710 20 38 (Article 20(1)(c) of Directive 2003/96/EC)",
              Instant.parse("2023-11-02T00:00:00Z"),
              Some(Instant.parse("2023-11-01T00:00:00Z")),
              Some(Update),
              None,
              Json.obj(
                "actionIdentification" -> "1099"
              ),
              Some(Excise42.phase),
              Some(Excise42.domain)
            )
          )
        ),
        Some(Excise42.phase),
        Some(Excise42.domain)
      )
      .futureValue

    instructions mustBe List(
      UpsertEntry(
        CodeListEntry(
          BC36,
          "E470",
          "Heavy fuel oil falling within CN codes 2710 19 62, 2710 19 66, 2710 19 67, 2710 20 32 and 2710 20 38 (Article 20(1)(c) of Directive 2003/96/EC)",
          Instant.parse("2023-11-02T00:00:00Z"),
          None,
          Some(Instant.parse("2023-11-01T00:00:00Z")),
          Json.obj(
            "actionIdentification" -> "1099"
          ),
          Some(Excise42.phase),
          Some(Excise42.domain)
        )
      )
    )
  }
}
