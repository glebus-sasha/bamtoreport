/*
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
    IMPORT MODULES / SUBWORKFLOWS / FUNCTIONS
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
*/
include { SAMTOOLS_SORMADUP         } from '../modules/nf-core/samtools/sormadup'
include { SAMTOOLS_SORT             } from '../modules/nf-core/samtools/sort'
include { SAMTOOLS_FIXMATE          } from '../modules/nf-core/samtools/fixmate'    
include { SAMTOOLS_MARKDUP          } from '../modules/nf-core/samtools/markdup'
include { SAMTOOLS_INDEX            } from '../modules/nf-core/samtools/index'
include { SAMTOOLS_FLAGSTAT         } from '../modules/nf-core/samtools/flagstat'
include { SAMTOOLS_STATS            } from '../modules/nf-core/samtools/stats'  
include { DEEPSOMATIC               } from '../modules/nf-core/deepsomatic'
include { MULTIQC                   } from '../modules/nf-core/multiqc'
include { paramsSummaryMap          } from 'plugin/nf-schema'
include { paramsSummaryMultiqc      } from '../subworkflows/nf-core/utils_nfcore_pipeline'
include { softwareVersionsToYAML    } from '../subworkflows/nf-core/utils_nfcore_pipeline'
include { methodsDescriptionText    } from '../subworkflows/local/utils_nfcore_bamtoreport_pipeline'

/*
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
    RUN MAIN WORKFLOW
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
*/

workflow BAMTOREPORT {

    take:
    bams
    fasta
    multiqc_config
    multiqc_logo
    multiqc_methods_description
    outdir

    main:

    def ch_versions = channel.empty()
    def ch_multiqc_files = channel.empty()
    
    SAMTOOLS_SORMADUP(
        bams,
        [[],[],[]]
    )
    ch_markdup_bams = SAMTOOLS_SORMADUP.out.bam
    ch_index          = SAMTOOLS_SORMADUP.out.csi
    //
    // MODULE: QC statistics
    //
    ch_bam_index = ch_markdup_bams
        .join(ch_index)

    SAMTOOLS_FLAGSTAT(
        ch_bam_index
        )
    ch_multiqc_files = ch_multiqc_files.mix(SAMTOOLS_FLAGSTAT.out.flagstat.map { _meta, file -> file })
    SAMTOOLS_STATS(
        ch_bam_index,
        [[],[],[]]
    )
    ch_multiqc_files = ch_multiqc_files.mix(SAMTOOLS_STATS.out.stats.map { _meta, file -> file })
    //
    // MODULE: DeepSomatic
    //
    // Собрать tumor и normal в один кортеж по meta.id
    /* ch_deepsomatic_input = ch_bam_index
        .map { meta, bam, bai ->
            [ meta.id, meta, bam, bai ]
        }
        .groupTuple(by: [0])
        .map { id, metas, bams, bais ->
            def tumorIdx = metas.findIndexOf { it.type == 'tumor' }
            def bloodIdx = metas.findIndexOf { it.type == 'blood' }
            def tumorMeta = metas[tumorIdx]
            def bloodMeta = metas[bloodIdx]
            def combinedMeta = tumorMeta + [ patient_id: tumorMeta.patient_id, type: 'tumor_normal_pair' ]
            [
                combinedMeta,
                bams[bloodIdx],    // input_normal
                bais[bloodIdx],    // index_normal
                bams[tumorIdx],    // input_tumor
                bais[tumorIdx],    // index_tumor
                []                 // intervals: весь геном
            ]
        } */

/*     DEEPSOMATIC(
        ch_deepsomatic_input,
        ch_fasta.map { meta -> [ meta, [], [] ] }.combine(ch_fai).map { meta, fai -> [ meta, fai ] },
        ch_fai.map { meta -> [ meta, [], [] ] }.combine(ch_gzi).map { meta, gzi -> [ meta, gzi ] },
    ) */
    //
    // Collate and save software versions
    //
    def topic_versions = channel.topic("versions")
        .distinct()
        .branch { entry ->
            versions_file: entry instanceof Path
            versions_tuple: true
        }

    def topic_versions_string = topic_versions.versions_tuple
        .map { process, tool, version ->
            [ process[process.lastIndexOf(':')+1..-1], "  ${tool}: ${version}" ]
        }
        .groupTuple(by:0)
        .map { process, tool_versions ->
            tool_versions.unique().sort()
            "${process}:\n${tool_versions.join('\n')}"
        }

    def ch_collated_versions = softwareVersionsToYAML(ch_versions.mix(topic_versions.versions_file))
        .mix(topic_versions_string)
        .collectFile(
            storeDir: "${outdir}/pipeline_info",
            name:  'bamtoreport_software_'  + 'mqc_'  + 'versions.yml',
            sort: true,
            newLine: true
        )

    //
    // MODULE: MultiQC
    //
    ch_multiqc_files = ch_multiqc_files.mix(ch_collated_versions)
    def ch_summary_params = paramsSummaryMap(workflow, parameters_schema: "nextflow_schema.json")
    def ch_workflow_summary = channel.value(paramsSummaryMultiqc(ch_summary_params))
    ch_multiqc_files = ch_multiqc_files.mix(ch_workflow_summary.collectFile(name: 'workflow_summary_mqc.yaml'))
    def ch_multiqc_custom_methods_description = multiqc_methods_description
        ? file(multiqc_methods_description, checkIfExists: true)
        : file("${projectDir}/assets/methods_description_template.yml", checkIfExists: true)
    def ch_methods_description = channel.value(methodsDescriptionText(ch_multiqc_custom_methods_description))
    ch_multiqc_files = ch_multiqc_files.mix(ch_methods_description.collectFile(name: 'methods_description_mqc.yaml', sort: true))
    MULTIQC(
        ch_multiqc_files.flatten().collect().map { files ->
            [
                [id: 'bamtoreport'],
                files,
                multiqc_config
                    ? file(multiqc_config, checkIfExists: true)
                    : file("${projectDir}/assets/multiqc_config.yml", checkIfExists: true),
                multiqc_logo ? file(multiqc_logo, checkIfExists: true) : [],
                [],
                [],
            ]
        }
    )
    emit:multiqc_report = MULTIQC.out.report.map { _meta, report -> [report] }.toList() // channel: /path/to/multiqc_report.html
    versions       = ch_versions                 // channel: [ path(versions.yml) ]
}

/*
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
    THE END
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
*/
