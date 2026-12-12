package np.abhyas

import android.content.Context
import android.graphics.*
import android.view.View
import android.view.MotionEvent
import androidx.core.graphics.PathParser
import kotlin.math.min

// 24-unit line icons. Text labels are always present for actions and navigation.
private val glyphs=listOf(
    "M3,11 L12,3 L21,11 V20 Q21,21 20,21 H15 V14 H9 V21 H4 Q3,21 3,20 Z",
    "M12,6 Q8,3 2,5 V19 Q8,17 12,20 Q16,17 22,19 V5 Q16,3 12,6 V20",
    "M4,11 C4,1 20,1 20,11 C20,20 10,23 5,17 M4,6 V11 H9 M12,8 V12 L15,14",
    "M9,4 H5 V21 H19 V4 H15 M9,3 H15 V7 H9 Z M8,12 H16 M8,16 H13",
    "M4,20 V14 H7 V20 Z M11,20 V9 H14 V20 Z M18,20 V4 H21 V20 Z",
    "M4,7 H9 M13,7 H20 M9,5 H13 V9 H9 Z M4,17 H13 M17,17 H20 M13,15 H17 V19 H13 Z",
    "M3,15 L8,10 L12,14 L21,5 M15,5 H21 V11",
    "M5,3 H19 V21 L12,16 L5,21 Z",
    "M3,21 L5,15 L17,3 Q18,2 19,3 L21,5 Q22,6 21,7 L9,19 Z M14,6 L18,10 M5,15 L9,19",
    "M5,4 V21 M5,5 Q9,1 14,5 Q17,7 21,4 V14 Q17,17 13,14 Q9,11 5,15"
)

class Glyph(context:Context,index:Int,color:Int):View(context) {
    private val path=PathParser.createPathFromPathData(glyphs[index])
    private val pen=Paint(Paint.ANTI_ALIAS_FLAG).apply {
        this.color=color;style=Paint.Style.STROKE;strokeCap=Paint.Cap.ROUND
        strokeJoin=Paint.Join.ROUND;strokeWidth=1.9f
    }
    override fun onDraw(c:Canvas) {
        c.translate((width-height)/2f,0f);c.scale(height/24f,height/24f);c.drawPath(path,pen)
    }
}

class Himal(context:Context):View(context) {
    private val fills=listOf(
        "#48867F" to "M0,62 L43,43 L65,51 L121,19 L152,38 L185,29 L230,55 L293,25 L360,57 V100 H0Z",
        "#8BD4C0" to "M0,81 L59,34 L95,58 L148,39 L194,62 L242,11 L277,44 L292,36 L360,83 V100 H0Z",
        "#F3F7DF" to "M202,53 L242,11 L277,44 L268,41 L257,44 L245,30 L240,39 L233,33 L221,49 L219,42 Z M35,53 L59,34 L82,50 L66,45 L59,49 L54,43Z",
        "#519D8B" to "M0,66 L32,72 L95,42 L181,80 L252,56 L272,64 L323,45 L360,60 V100 H0Z",
        "#2A7769" to "M0,59 L38,75 L101,63 L158,82 L211,71 L241,80 L300,57 L360,77 V100 H0Z",
        "#15594F" to "M0,76 L43,80 L98,70 L145,85 L202,88 L237,78 L275,77 L360,62 V100 H0Z",
        "#0D463F" to "M0,83 L55,87 L114,85 L195,97 L304,80 L360,89 V100 H0Z",
        "#E5EFB4" to "M71,98 Q125,85 160,87 Q202,87 188,82 Q174,78 210,73 Q184,78 197,82 Q206,88 164,89 Q119,89 92,98Z"
    ).map{Color.parseColor(it.first) to PathParser.createPathFromPathData(it.second)}
    private val brush=Paint(Paint.ANTI_ALIAS_FLAG)
    override fun onDraw(c:Canvas) {
        val sx=width/360f;val sy=height/100f
        brush.color=0xffffbc7b.toInt()
        c.drawCircle(192*sx,32*sy,21*min(sx,sy),brush)
        c.scale(sx,sy)
        fills.forEach{brush.color=it.first;c.drawPath(it.second,brush)}
    }
}

class Dial(context:Context,private val value:Int,private val total:Int,private val colors:Palette):View(context) {
    private val pen=Paint(Paint.ANTI_ALIAS_FLAG).apply {style=Paint.Style.STROKE;strokeCap=Paint.Cap.ROUND}
    override fun onDraw(c:Canvas) {
        val d=width*.1f
        pen.strokeWidth=d;pen.color=colors.line;pen.style=Paint.Style.STROKE
        c.drawCircle(width*.5f,height*.5f,width*.5f-d,pen)
        pen.color=colors.teal
        c.drawArc(d,d,width-d,height-d,-90f,360f*value.coerceIn(0,total)/total,false,pen)
        pen.style=Paint.Style.FILL;pen.textAlign=Paint.Align.CENTER
        pen.textSize=width*.225f;pen.isFakeBoldText=true
        c.drawText("${value*100/total}%",width*.5f,height*.58f,pen)
    }
}

class Scratch(context:Context,private val colors:Palette):View(context) {
    private val strokes=mutableListOf<Path>()
    private val pen=Paint(Paint.ANTI_ALIAS_FLAG).apply {
        strokeWidth=resources.displayMetrics.density*2.6f;strokeCap=Paint.Cap.ROUND;strokeJoin=Paint.Join.ROUND
    }
    init {setBackgroundColor(colors.paper);contentDescription="Handwritten working area"}
    fun undo(){if(strokes.isNotEmpty())strokes.removeAt(strokes.lastIndex);invalidate()}
    fun clear(){strokes.clear();invalidate()}
    override fun onTouchEvent(e:MotionEvent):Boolean {
        when(e.actionMasked) {
            MotionEvent.ACTION_DOWN -> {parent?.requestDisallowInterceptTouchEvent(true);strokes.add(Path().apply{moveTo(e.x,e.y);lineTo(e.x+.1f,e.y)})}
            MotionEvent.ACTION_MOVE -> strokes.lastOrNull()?.lineTo(e.x,e.y)
            MotionEvent.ACTION_UP -> {parent?.requestDisallowInterceptTouchEvent(false);performClick()}
        }
        invalidate()
        return true
    }
    override fun performClick():Boolean {super.performClick();return true}
    override fun onDraw(c:Canvas) {
        pen.style=Paint.Style.FILL;pen.color=colors.line
        val step=(20*resources.displayMetrics.density).toInt()
        for(x in step until width step step)for(y in step until height step step)c.drawCircle(x.toFloat(),y.toFloat(),pen.strokeWidth*.36f,pen)
        pen.style=Paint.Style.STROKE;pen.color=colors.ink
        strokes.forEach {c.drawPath(it,pen)}
    }
}
